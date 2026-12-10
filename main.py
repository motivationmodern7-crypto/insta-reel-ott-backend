import base64
import json
import os
import re
import subprocess
import tempfile
import uuid
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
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
    no_tags = re.sub(r"#\S+", "", raw or "")
    return re.sub(r"\s+", " ", no_tags).strip()


def normalize_username(raw_user: str | None, url: str) -> str:
    candidate = (raw_user or "").strip().lstrip("@").strip()
    if candidate and not candidate.isdigit():
        if " " not in candidate:
            return f"@{candidate}"
        return candidate

    parsed = urlparse(url)
    parts = [p for p in parsed.path.split("/") if p]
    if len(parts) >= 2 and parts[0].lower() not in {"reel", "reels", "p", "tv", "stories"}:
        return f"@{parts[0]}"
    return "@instagram_creator"


def get_ffmpeg_path() -> str | None:
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None


def inspect_media_streams(ffmpeg_exe: str | None, file_path: str) -> str:
    if not ffmpeg_exe:
        return "ffmpeg not available"
    try:
        proc = subprocess.run(
            [ffmpeg_exe, "-hide_banner", "-i", file_path],
            capture_output=True,
            text=True,
            timeout=20,
        )
        output = (proc.stderr or "") + "\n" + (proc.stdout or "")
        streams = [line.strip() for line in output.splitlines() if "Stream #" in line]
        return " | ".join(streams) if streams else "No streams found"
    except Exception as exc:
        return f"Inspect error: {exc}"


def transcode_to_compatible_mp4(ffmpeg_exe: str, input_path: str, output_path: str) -> bool:
    cmd = [
        ffmpeg_exe,
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-i",
        input_path,
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-crf",
        "24",
        "-pix_fmt",
        "yuv420p",
        "-c:a",
        "aac",
        "-b:a",
        "128k",
        "-movflags",
        "+faststart",
        output_path,
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        if proc.returncode != 0:
            print(f"[FFMPEG TRANSCODE ERR] {(proc.stderr or proc.stdout).strip()}")
            return False
        return os.path.isfile(output_path) and os.path.getsize(output_path) > 0
    except Exception as exc:
        print(f"[FFMPEG TRANSCODE EXC] {exc}")
        return False


def download_reel_media(url: str) -> tuple[bytes, bytes | None, str, str, str]:
    with tempfile.TemporaryDirectory() as tmpdir:
        output_template = os.path.join(tmpdir, "raw_reel.%(ext)s")
        ffmpeg_exe = get_ffmpeg_path()

        cmd = [
            "yt-dlp",
            "--no-playlist",
            "--sleep-interval",
            "2",
            "--max-sleep-interval",
            "5",
            "--write-thumbnail",
            "--write-info-json",
            "--convert-thumbnails",
            "jpg",
            "-f",
            "bv*+ba/b",
            "-o",
            output_template,
        ]

        if ffmpeg_exe:
            cmd.extend(["--ffmpeg-location", ffmpeg_exe])

        if IG_COOKIES_B64:
            cookies_path = os.path.join(tmpdir, "cookies.txt")
            with open(cookies_path, "wb") as cf:
                cf.write(base64.b64decode(IG_COOKIES_B64))
            cmd.extend(["--cookies", cookies_path])

        cmd.append(url)

        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        if proc.stdout:
            print(f"[YT-DLP OUT] {proc.stdout[-1500:]}")
        if proc.returncode != 0:
            err_msg = (proc.stderr or proc.stdout or "yt-dlp failed").strip()
            raise RuntimeError(f"Reel download error: {err_msg}")
        elif proc.stderr:
            print(f"[YT-DLP ERR] {proc.stderr[-1000:]}")

        video_bytes = None
        thumb_bytes = None
        thumb_ext = "jpg"
        caption_context = ""
        raw_username = ""

        files_in_dir = os.listdir(tmpdir)
        video_candidates = [
            f for f in files_in_dir
            if f.lower().endswith((".mp4", ".webm", ".mkv", ".mov", ".m4v"))
            and not f.lower().endswith(".part")
        ]
        # Sabse badi downloaded video file chunein
        video_candidates.sort(
            key=lambda name: os.path.getsize(os.path.join(tmpdir, name)),
            reverse=True,
        )

        if video_candidates:
            raw_video_path = os.path.join(tmpdir, video_candidates[0])
            print(f"[RAW VIDEO] {video_candidates[0]} -> {inspect_media_streams(ffmpeg_exe, raw_video_path)}")

            final_mp4_path = os.path.join(tmpdir, "final_reel.mp4")
            if ffmpeg_exe and transcode_to_compatible_mp4(ffmpeg_exe, raw_video_path, final_mp4_path):
                print(f"[FINAL MP4] {inspect_media_streams(ffmpeg_exe, final_mp4_path)}")
                with open(final_mp4_path, "rb") as vf:
                    video_bytes = vf.read()
            else:
                with open(raw_video_path, "rb") as vf:
                    video_bytes = vf.read()

        for fname in files_in_dir:
            fpath = os.path.join(tmpdir, fname)
            if not os.path.isfile(fpath):
                continue
            lower = fname.lower()
            if lower.endswith((".jpg", ".jpeg", ".png", ".webp")) and thumb_bytes is None:
                thumb_ext = (
                    "png"
                    if lower.endswith(".png")
                    else ("webp" if lower.endswith(".webp") else "jpg")
                )
                with open(fpath, "rb") as tf:
                    thumb_bytes = tf.read()
            elif lower.endswith(".info.json"):
                try:
                    with open(fpath, "r", encoding="utf-8") as jf:
                        info = json.load(jf)

                    raw_uploader = (
                        info.get("uploader")
                        or info.get("channel")
                        or info.get("creator")
                        or ""
                    ).strip()
                    raw_id = str(
                        info.get("uploader_id")
                        or info.get("channel_id")
                        or ""
                    ).strip()

                    if raw_id and not raw_id.isdigit():
                        raw_username = raw_id
                    elif raw_uploader and not raw_uploader.isdigit():
                        raw_username = raw_uploader
                    else:
                        raw_username = raw_uploader or raw_id

                    desc = clean_caption_text(info.get("description") or info.get("title") or "")
                    parts = [p for p in [raw_uploader, desc[:300]] if p]
                    caption_context = " — ".join(parts)
                except Exception:
                    pass

        if not video_bytes:
            raise RuntimeError("Downloaded video file not found")

        ig_username = normalize_username(raw_username, url)
        return video_bytes, thumb_bytes, thumb_ext, caption_context, ig_username


def upload_thumbnail_to_supabase(thumb_bytes: bytes | None, ext: str, user_id: str) -> str | None:
    if not thumb_bytes:
        return None

    content_type = (
        "image/png"
        if ext == "png"
        else ("image/webp" if ext == "webp" else "image/jpeg")
    )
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


def send_video_to_telegram(video_bytes: bytes, caption: str) -> tuple[str, str | None]:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHANNEL_ID:
        raise RuntimeError("Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHANNEL_ID")

    api_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendVideo"
    files = {"video": ("reel.mp4", video_bytes, "video/mp4")}
    data = {
        "chat_id": TELEGRAM_CHANNEL_ID,
        "caption": caption[:1024],
        "supports_streaming": "true",
    }

    with httpx.Client(timeout=120.0) as client:
        resp = client.post(api_url, data=data, files=files)
        payload = resp.json()

    if not resp.is_success or not payload.get("ok"):
        raise RuntimeError(f"Telegram upload failed: {payload}")

    result = payload.get("result") or {}
    message_id = result["message_id"]
    video_obj = result.get("video") or result.get("animation") or result.get("document") or {}
    file_id = video_obj.get("file_id")
    return build_telegram_link(TELEGRAM_CHANNEL_ID, message_id), file_id


def classify_reel(url: str, custom_title: str | None, context_text: str, ig_username: str) -> tuple[str, str]:
    fallback_title = (
        custom_title.strip()
        if custom_title
        else (context_text[:65].strip() if context_text else f"Reel by {ig_username}")
    )

    if not genai_client:
        return fallback_title[:80], "Entertainment"

    try:
        prompt = (
            "Analyze this Instagram Reel details and generate a crisp, engaging OTT title (3 to 6 words, "
            "no hashtags, no generic words like 'Instagram Reel Video') and a single category.\n"
            f"Creator: {ig_username}\n"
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


def delete_telegram_message_if_possible(video_url: str | None) -> None:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHANNEL_ID or not video_url:
        return
    match = re.search(r"https?://t\.me/(?:c/\d+|[^/]+)/(\d+)", video_url.strip())
    if not match:
        return
    message_id = int(match.group(1))
    api_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/deleteMessage"
    try:
        with httpx.Client(timeout=20.0) as client:
            client.post(api_url, json={"chat_id": TELEGRAM_CHANNEL_ID, "message_id": message_id})
    except Exception:
        pass


def get_telegram_file_download_url(file_id: str) -> str:
    if not TELEGRAM_BOT_TOKEN:
        raise RuntimeError("Missing TELEGRAM_BOT_TOKEN")
    api_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getFile"
    with httpx.Client(timeout=30.0) as client:
        resp = client.get(api_url, params={"file_id": file_id})
        payload = resp.json()
    if not resp.is_success or not payload.get("ok"):
        raise RuntimeError(f"Telegram getFile failed: {payload}")
    file_path = (payload.get("result") or {}).get("file_path")
    if not file_path:
        raise RuntimeError("Telegram file_path missing")
    return f"https://api.telegram.org/file/bot{TELEGRAM_BOT_TOKEN}/{file_path}"


def _probe_file_size(file_url: str) -> int:
    try:
        with httpx.Client(timeout=15.0, follow_redirects=True) as client:
            head_resp = client.head(file_url)
            if head_resp.is_success:
                cl = head_resp.headers.get("content-length")
                if cl and cl.isdigit() and int(cl) > 0:
                    return int(cl)
    except Exception:
        pass

    try:
        with httpx.Client(timeout=20.0, follow_redirects=True) as client:
            with client.stream("GET", file_url, headers={"Range": "bytes=0-0"}) as r:
                if r.status_code in (200, 206):
                    cr = r.headers.get("content-range", "")
                    m = re.search(r"/(\d+)$", cr.strip())
                    if m:
                        return int(m.group(1))
                    cl = r.headers.get("content-length")
                    if r.status_code == 200 and cl and cl.isdigit() and int(cl) > 0:
                        return int(cl)
    except Exception:
        pass

    return 0


def _stream_upstream_bytes(file_url: str, req_headers: dict[str, str] | None = None):
    client = httpx.Client(timeout=120.0, follow_redirects=True)
    try:
        with client.stream("GET", file_url, headers=req_headers or {}) as upstream:
            upstream.raise_for_status()
            for chunk in upstream.iter_bytes(chunk_size=32768):
                if chunk:
                    yield chunk
    finally:
        client.close()


@app.get("/")
def health():
    return {"status": "ok"}


@app.post("/api/reels/process")
def process_reel(payload: ReelRequest):
    url = payload.url.strip()
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Invalid URL")

    try:
        video_bytes, thumb_bytes, thumb_ext, caption_context, ig_username = download_reel_media(url)
        ai_title, category = classify_reel(url, payload.title, caption_context, ig_username)
        thumbnail_url = upload_thumbnail_to_supabase(thumb_bytes, thumb_ext, payload.user_id)

        tg_caption = (
            f"{ai_title}\n"
            f"Category: {category}\n"
            f"Creator: {ig_username}\n"
            f"Instagram: {url}"
        )
        telegram_link, tg_file_id = send_video_to_telegram(video_bytes, tg_caption)

        row = {
            "user_id": payload.user_id,
            "video_url": telegram_link,
            "tg_file_id": tg_file_id,
            "thumbnail_url": thumbnail_url,
            "ai_title": ai_title,
            "category": category,
            "ig_username": ig_username,
            "source_url": url,
        }
        res = supabase.table("user_reels").insert(row).execute()
        return {
            "status": "ok",
            "telegram_url": telegram_link,
            "tg_file_id": tg_file_id,
            "thumbnail_url": thumbnail_url,
            "ig_username": ig_username,
            "source_url": url,
            "data": res.data,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Processing failed: {str(e)}")


@app.get("/api/reels/{reel_id}/stream")
def stream_reel(reel_id: str, request: Request):
    try:
        res = supabase.table("user_reels").select("*").eq("id", reel_id).execute()
        rows = res.data or []
        if not rows:
            raise HTTPException(status_code=404, detail="Reel not found")

        reel = rows[0]
        file_id = (reel.get("tg_file_id") or "").strip()
        if not file_id:
            raise HTTPException(
                status_code=400,
                detail="Is reel ka Telegram file_id save nahi hai. Naya reel add karein.",
            )

        file_url = get_telegram_file_download_url(file_id)
        total_size = _probe_file_size(file_url)
        range_header = request.headers.get("range")

        headers = {
            "Accept-Ranges": "bytes",
            "Cache-Control": "no-cache",
        }

        if range_header and total_size > 0:
            match = re.match(r"bytes=(\d+)-(\d*)", range_header.strip())
            if match:
                start = int(match.group(1))
                end = int(match.group(2)) if match.group(2) else total_size - 1
                end = min(end, total_size - 1)
                if start <= end:
                    chunk_len = end - start + 1
                    headers["Content-Range"] = f"bytes {start}-{end}/{total_size}"
                    headers["Content-Length"] = str(chunk_len)
                    return StreamingResponse(
                        _stream_upstream_bytes(file_url, {"Range": f"bytes={start}-{end}"}),
                        status_code=206,
                        media_type="video/mp4",
                        headers=headers,
                    )

        if total_size > 0:
            headers["Content-Length"] = str(total_size)

        return StreamingResponse(
            _stream_upstream_bytes(file_url),
            status_code=200,
            media_type="video/mp4",
            headers=headers,
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Stream error: {str(e)}")


@app.delete("/api/reels/{reel_id}")
def delete_reel(reel_id: str, user_id: str):
    try:
        existing = (
            supabase.table("user_reels")
            .select("*")
            .eq("id", reel_id)
            .eq("user_id", user_id)
            .execute()
        )
        rows = existing.data or []
        if not rows:
            raise HTTPException(status_code=404, detail="Reel not found")

        reel_row = rows[0]
        delete_telegram_message_if_possible(reel_row.get("video_url"))

        supabase.table("user_reels").delete().eq("id", reel_id).eq("user_id", user_id).execute()
        return {"status": "ok", "deleted_id": reel_id}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Delete failed: {str(e)}")
