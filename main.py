import base64
import json
import os
import re
import subprocess
import tempfile
import uuid

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from google import genai
from pydantic import BaseModel
from supabase import create_client

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY") or os.environ["SUPABASE_SERVICE_KEY"]
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHANNEL_ID = os.environ.get("TELEGRAM_CHANNEL_ID", "-1005845782501").strip()
IG_COOKIES_B64 = os.environ.get("IG_COOKIES_B64", "").strip()
THUMBNAIL_BUCKET = os.environ.get("THUMBNAIL_BUCKET", "reel-thumbnails").strip()

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
genai_client = genai.Client(api_key=GEMINI_API_KEY) if GEMINI_API_KEY else None


class ReelRequest(BaseModel):
    url: str
    user_id: str
    title: str | None = None


def build_telegram_link(chat_id: str, message_id: int) -> str:
    chat_str = str(chat_id).strip()
    if chat_str.startswith("-100"):
        internal_id = chat_str[4:]
        return f"https://t.me/c/{internal_id}/{message_id}"
    clean_username = chat_str.lstrip("@")
    return f"https://t.me/{clean_username}/{message_id}"


def clean_caption_text(raw: str) -> str:
    # Hashtags aur extra whitespace clean karein
    no_tags = re.sub(r"#\S+", "", raw or "")
    cleaned = re.sub(r"\s+", " ", no_tags).strip()
    return cleaned


def download_reel_media(url: str) -> tuple[bytes, bytes | None, str, str]:
    with tempfile.TemporaryDirectory() as tmpdir:
        output_template = os.path.join(tmpdir, "reel.%(ext)s")
        info_template = os.path.join(tmpdir, "reel")
        cmd = [
            "yt-dlp",
            "--no-playlist",
            "--no-warnings",
            "--write-thumbnail",
            "--write-info-json",
            "--convert-thumbnails",
            "jpg",
            "-f",
            "mp4/best",
            "-o",
            output_template,
        ]

        if IG_COOKIES_B64:
            cookies_path = os.path.join(tmpdir, "cookies.txt")
            with open(cookies_path, "wb") as cf:
                cf.write(base64.b64decode(IG_COOKIES_B64))
            cmd.extend(["--cookies", cookies_path])

        cmd.append(url)

        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        if proc.returncode != 0:
            err_msg = (proc.stderr or proc.stdout or "yt-dlp failed").strip()
            raise RuntimeError(f"Reel download error: {err_msg}")

        video_bytes = None
        thumb_bytes = None
        thumb_ext = "jpg"
        caption_context = ""

        for fname in os.listdir(tmpdir):
            fpath = os.path.join(tmpdir, fname)
            if not os.path.isfile(fpath):
                continue
            lower = fname.lower()
            if lower.endswith((".mp4", ".webm", ".mkv", ".mov")) and video_bytes is None:
                with open(fpath, "rb") as vf:
                    video_bytes = vf.read()
            elif lower.endswith((".jpg", ".jpeg", ".png", ".webp")) and thumb_bytes is None:
                thumb_ext = "png" if lower.endswith(".png") else ("webp" if lower.endswith(".webp") else "jpg")
                with open(fpath, "rb") as tf:
                    thumb_bytes = tf.read()
            elif lower.endswith(".info.json"):
                try:
                    with open(fpath, "r", encoding="utf-8") as jf:
                        info = json.load(jf)
                    desc = clean_caption_text(info.get("description") or info.get("title") or "")
                    uploader = (info.get("uploader") or info.get("channel") or "").strip()
                    parts = [p for p in [uploader, desc[:300]] if p]
                    caption_context = " — ".join(parts)
                except Exception:
                    pass

        if not video_bytes:
            raise RuntimeError("Downloaded video file not found")

        return video_bytes, thumb_bytes, thumb_ext, caption_context


def upload_thumbnail_to_supabase(thumb_bytes: bytes | None, ext: str, user_id: str) -> str | None:
    if not thumb_bytes:
        return None

    content_type = "image/png" if ext == "png" else ("image/webp" if ext == "webp" else "image/jpeg")
    object_path = f"{user_id}/{uuid.uuid4().hex}.{ext}"

    try:
        supabase.storage.from_(THUMBNAIL_BUCKET).upload(
            path=object_path,
            file=thumb_bytes,
            file_options={"content-type": content_type, "upsert": "true"},
        )
        return supabase.storage.from_(THUMBNAIL_BUCKET).get_public_url(object_path)
    except Exception:
        return None


def send_video_to_telegram(video_bytes: bytes, caption: str) -> str:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHANNEL_ID:
        raise RuntimeError("Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHANNEL_ID")

    api_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendVideo"
    files = {"video": ("reel.mp4", video_bytes, "video/mp4")}
    data = {
        "chat_id": TELEGRAM_CHANNEL_ID,
        "caption": caption[:1024],
    }

    with httpx.Client(timeout=120.0) as client:
        resp = client.post(api_url, data=data, files=files)
        payload = resp.json()

    if not resp.is_success or not payload.get("ok"):
        raise RuntimeError(f"Telegram upload failed: {payload}")

    message_id = payload["result"]["message_id"]
    return build_telegram_link(TELEGRAM_CHANNEL_ID, message_id)


def classify_reel(url: str, custom_title: str | None, context_text: str) -> tuple[str, str]:
    fallback_title = (
        custom_title.strip()
        if custom_title
        else (context_text[:65].strip() if context_text else "Saved Instagram Reel")
    )

    if not genai_client:
        return fallback_title[:80], "Entertainment"

    try:
        prompt = (
            "Analyze this Instagram Reel details and generate a crisp, engaging OTT title (3 to 6 words, "
            "no hashtags, no generic words like 'Instagram Reel Video') and a single category.\n"
            f"Context: {context_text or 'No caption available'}\n"
            f"URL: {url}\n"
            "Reply ONLY in this exact format:\n"
            "TITLE: <3-6 word catchy title>\n"
            "CATEGORY: <Entertainment | Lifestyle | Motivation | Fitness | Comedy | Tech | Education | Travel | Other>"
        )
        resp = genai_client.models.generate_content(
            model="gemini-2.5-flash",
            contents=prompt,
        )
        text = (resp.text or "").strip()
        title_match = re.search(r"TITLE:\s*(.+)", text, re.IGNORECASE)
        cat_match = re.search(r"CATEGORY:\s*(.+)", text, re.IGNORECASE)

        ai_title = (
            custom_title.strip()
            if custom_title
            else (title_match.group(1).strip().strip('"').strip("'") if title_match else fallback_title)
        )
        category = cat_match.group(1).strip().strip('"').strip("'") if cat_match else "Entertainment"
        return ai_title[:80], category[:40]
    except Exception:
        return fallback_title[:80], "Entertainment"


@app.get("/")
def health():
    return {"status": "ok"}


@app.post("/api/reels/process")
def process_reel(payload: ReelRequest):
    url = payload.url.strip()
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Invalid URL")

    try:
        video_bytes, thumb_bytes, thumb_ext, caption_context = download_reel_media(url)
        ai_title, category = classify_reel(url, payload.title, caption_context)
        thumbnail_url = upload_thumbnail_to_supabase(thumb_bytes, thumb_ext, payload.user_id)
        telegram_link = send_video_to_telegram(video_bytes, f"{ai_title} | {category}")

        row = {
            "user_id": payload.user_id,
            "video_url": telegram_link,
            "thumbnail_url": thumbnail_url,
            "ai_title": ai_title,
            "category": category,
        }
        res = supabase.table("user_reels").insert(row).execute()
        return {
            "status": "ok",
            "telegram_url": telegram_link,
            "thumbnail_url": thumbnail_url,
            "data": res.data,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Processing failed: {str(e)}")
