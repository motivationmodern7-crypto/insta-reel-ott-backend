import os
import re
import subprocess
import tempfile
from urllib.parse import urlparse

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
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHANNEL_ID = os.environ.get("TELEGRAM_CHANNEL_ID", "-1005845782501")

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


def download_reel_video(url: str) -> bytes:
    with tempfile.TemporaryDirectory() as tmpdir:
        output_template = os.path.join(tmpdir, "reel.%(ext)s")
        cmd = [
            "yt-dlp",
            "--no-playlist",
            "--no-warnings",
            "-f",
            "mp4/best",
            "-o",
            output_template,
            url,
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        if proc.returncode != 0:
            err_msg = (proc.stderr or proc.stdout or "yt-dlp failed").strip()
            raise RuntimeError(f"Reel download error: {err_msg}")

        files = [
            os.path.join(tmpdir, f)
            for f in os.listdir(tmpdir)
            if os.path.isfile(os.path.join(tmpdir, f))
        ]
        if not files:
            raise RuntimeError("Downloaded video file not found")

        with open(files[0], "rb") as f:
            return f.read()


def send_video_to_telegram(video_bytes: bytes, caption: str) -> str:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHANNEL_ID:
        raise RuntimeError("Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHANNEL_ID")

    api_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendVideo"
    files = {"video": ("reel.mp4", video_bytes, "video/mp4")}
    data = {
        "chat_id": str(TELEGRAM_CHANNEL_ID).strip(),
        "caption": caption[:1024],
    }

    with httpx.Client(timeout=120.0) as client:
        resp = client.post(api_url, data=data, files=files)
        payload = resp.json()

    if not resp.is_success or not payload.get("ok"):
        raise RuntimeError(f"Telegram upload failed: {payload}")

    message_id = payload["result"]["message_id"]
    return build_telegram_link(TELEGRAM_CHANNEL_ID, message_id)


def classify_reel(url: str, custom_title: str | None) -> tuple[str, str]:
    parsed = urlparse(url)
    clean_path = re.sub(r"[-_/]+", " ", parsed.path).strip() or "Instagram Reel"
    fallback_title = custom_title.strip() if custom_title else clean_path[:60]

    if not genai_client:
        return fallback_title, "Reels"

    try:
        prompt = (
            f"Given this Instagram Reel URL: {url} and optional title: {custom_title or 'none'}, "
            "return ONLY two lines:\n"
            "TITLE: <short clean title up to 6 words>\n"
            "CATEGORY: <single category like Entertainment, Education, Tech, Motivation, Fitness, Comedy, Other>"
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
            else (title_match.group(1).strip() if title_match else fallback_title)
        )
        category = cat_match.group(1).strip() if cat_match else "Reels"
        return ai_title[:80], category[:40]
    except Exception:
        return fallback_title, "Reels"


@app.get("/")
def health():
    return {"status": "ok"}


@app.post("/api/reels/process")
def process_reel(payload: ReelRequest):
    url = payload.url.strip()
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Invalid URL")

    try:
        ai_title, category = classify_reel(url, payload.title)
        video_bytes = download_reel_video(url)
        telegram_link = send_video_to_telegram(video_bytes, f"{ai_title} | {category}")

        row = {
            "user_id": payload.user_id,
            "video_url": telegram_link,
            "thumbnail_url": None,
            "ai_title": ai_title,
            "category": category,
        }
        res = supabase.table("user_reels").insert(row).execute()
        return {"status": "ok", "telegram_url": telegram_link, "data": res.data}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Processing failed: {str(e)}")
