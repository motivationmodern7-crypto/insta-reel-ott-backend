import asyncio
import base64
import gc
import json
import os
import random
import re
import subprocess
import tempfile
import time
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from urllib.parse import urlparse

import httpx
from fastapi import BackgroundTasks, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse, StreamingResponse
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
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHANNEL_ID = os.environ.get("TELEGRAM_CHANNEL_ID", "-1005845782501").strip()
IG_COOKIES_B64 = os.environ.get("IG_COOKIES_B64", "").strip()
FB_COOKIES_B64 = os.environ.get("FB_COOKIES_B64", "").strip()
YT_COOKIES_B64 = os.environ.get("YT_COOKIES_B64", "").strip()
PIXABAY_API_KEY = os.environ.get("PIXABAY_API_KEY", "").strip()
RAPIDAPI_KEY = os.environ.get("RAPIDAPI_KEY", "").strip()
THUMBNAIL_BUCKET = os.environ.get("THUMBNAIL_BUCKET", "reel-thumbnails").strip()
PUBLIC_BACKEND_URL = os.environ.get(
    "PUBLIC_BACKEND_URL", "https://insta-reel-ott-backend.onrender.com"
).strip().rstrip("/")
LIVE_POLL_INTERVAL_SECONDS = max(60, int(os.environ.get("LIVE_POLL_INTERVAL_SECONDS", "120")))
DEFAULT_USER_UUID = os.environ.get(
    "DEFAULT_USER_UUID", "b2e9e0d1-760b-4e83-a617-72e5777eb626"
).strip()

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
_cron_sync_running = False


class ReelRequest(BaseModel):
    url: str
    user_id: str | None = None
    title: str | None = None
    category: str | None = None


class CategoryUpdateRequest(BaseModel):
    category: str
    user_id: str | None = None


class AutoFetchRequest(BaseModel):
    category: str = "General"
    user_id: str | None = None
    keyword: str | None = None


class FollowedCreatorCreateRequest(BaseModel):
    platform: str
    handle_or_url: str
    category: str = "General"
    auto_upload: bool = True
    sync_now: bool = True
    user_id: str | None = None


class FollowedCreatorUpdateRequest(BaseModel):
    auto_upload: bool | None = None
    category: str | None = None
    user_id: str | None = None


class SyncCreatorsRequest(BaseModel):
    user_id: str | None = None
    creator_id: str | None = None


def resolve_user_uuid(raw_user_id: str | None) -> str:
    candidate = (raw_user_id or "").strip()
    if candidate:
        try:
            return str(uuid.UUID(candidate))
        except ValueError:
            pass
    return DEFAULT_USER_UUID


def extract_youtube_id(raw_url: str) -> str | None:
    patterns = [
        r"(?:youtube\.com/shorts/)([A-Za-z0-9_-]{11})",
        r"(?:youtube\.com/watch\?.*v=)([A-Za-z0-9_-]{11})",
        r"(?:youtu\.be/)([A-Za-z0-9_-]{11})",
        r"(?:youtube\.com/embed/)([A-Za-z0-9_-]{11})",
    ]
    for pat in patterns:
        m = re.search(pat, raw_url.strip(), re.IGNORECASE)
        if m:
            return m.group(1)
    return None


def canonicalize_ig_url(raw_url: str) -> str:
    yt_id = extract_youtube_id(raw_url)
    if yt_id:
        if "/shorts/" in raw_url.lower():
            return f"https://www.youtube.com/shorts/{yt_id}"
        return f"https://www.youtube.com/watch?v={yt_id}"

    parsed = urlparse(raw_url.strip())
    host = (parsed.netloc or "").lower()
    parts = [p for p in parsed.path.split("/") if p]

    if "instagram.com" in host:
        if len(parts) >= 3 and parts[0].lower() == "stories":
            return f"https://www.instagram.com/stories/{parts[1]}/{parts[2]}/"
        if len(parts) >= 2 and parts[0].lower() in {"reel", "reels", "p", "tv"}:
            kind = "reel" if parts[0].lower() in {"reel", "reels"} else parts[0].lower()
            code = parts[1].strip()
            return f"https://www.instagram.com/{kind}/{code}/"
        return f"{parsed.scheme}://{parsed.netloc}{parsed.path}".rstrip("/") + "/"

    if any(d in host for d in ("facebook.com", "fb.watch", "fb.com")):
        if parsed.query and "v=" in parsed.query:
            return f"{parsed.scheme}://{parsed.netloc}{parsed.path}?{parsed.query}"
        return f"{parsed.scheme}://{parsed.netloc}{parsed.path}".rstrip("/")

    return raw_url.strip()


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
    host = (parsed.netloc or "").lower()
    parts = [p for p in parsed.path.split("/") if p]

    if len(parts) >= 2 and parts[0].lower() == "stories" and parts[1].lower() != "highlights":
        return f"@{parts[1]}"

    ignored = {"reel", "reels", "p", "tv", "stories", "share", "watch", "videos", "video", "groups", "shorts"}
    if len(parts) >= 2 and parts[0].lower() not in ignored:
        return f"@{parts[0]}"
    if any(d in host for d in ("facebook.com", "fb.watch", "fb.com")):
        return "@facebook_creator"
    if any(d in host for d in ("youtube.com", "youtu.be")):
        return "@youtube_creator"
    if "pixabay.com" in host:
        return "@pixabay_creator"
    return "@instagram_creator"


def parse_netscape_cookies_b64(b64_str: str) -> tuple[str, dict[str, str]]:
    if not b64_str:
        return "", {}
    try:
        raw_text = base64.b64decode(b64_str).decode("utf-8", errors="ignore")
    except Exception:
        return "", {}

    cookie_map: dict[str, str] = {}
    for line in raw_text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) >= 7:
            domain = parts[0].lower()
            name = parts[5].strip()
            value = parts[6].strip()
            if "instagram.com" in domain and name:
                cookie_map[name] = value
        elif "=" in line and "\t" not in line:
            for chunk in line.split(";"):
                if "=" in chunk:
                    k, v = chunk.split("=", 1)
                    if k.strip():
                        cookie_map[k.strip()] = v.strip()

    cookie_header = "; ".join(f"{k}={v}" for k, v in cookie_map.items())
    return cookie_header, cookie_map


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
            timeout=15,
        )
        output = (proc.stderr or "") + "\n" + (proc.stdout or "")
        streams = [line.strip() for line in output.splitlines() if "Stream #" in line]
        return " | ".join(streams) if streams else "No streams found"
    except Exception as exc:
        return f"Inspect error: {exc}"


def convert_image_to_mp4(ffmpeg_exe: str, image_path: str, out_mp4_path: str, duration: int = 5) -> bytes:
    cmd = [
        ffmpeg_exe,
        "-y",
        "-loop", "1",
        "-i", image_path,
        "-t", str(duration),
        "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2",
        "-c:v", "libx264",
        "-pix_fmt", "yuv420p",
        "-movflags", "+faststart",
        out_mp4_path,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    if proc.returncode != 0 or not os.path.isfile(out_mp4_path):
        raise RuntimeError(f"Photo story conversion failed: {(proc.stderr or '').strip()}")
    with open(out_mp4_path, "rb") as vf:
        return vf.read()


def extract_video_thumbnail(ffmpeg_exe: str | None, video_path: str, out_jpg_path: str) -> bytes | None:
    if not ffmpeg_exe:
        return None
    try:
        subprocess.run(
            [ffmpeg_exe, "-y", "-i", video_path, "-ss", "00:00:01", "-vframes", "1", out_jpg_path],
            capture_output=True,
            timeout=20,
        )
        if os.path.isfile(out_jpg_path):
            with open(out_jpg_path, "rb") as tf:
                return tf.read()
    except Exception:
        pass
    return None


def download_youtube_via_rapidapi(url: str, yt_id: str) -> tuple[bytes, bytes | None, str, str, str]:
    if not RAPIDAPI_KEY:
        raise RuntimeError(
            "YouTube MP4 download karne ke liye Render Environment mein RAPIDAPI_KEY add karein."
        )

    watch_url = f"https://www.youtube.com/watch?v={yt_id}"
    rapid_headers = {
        "x-rapidapi-host": "youtube-info-download-api.p.rapidapi.com",
        "x-rapidapi-key": RAPIDAPI_KEY,
    }

    yt_title = ""
    yt_author = "@youtube_creator"
    thumb_bytes = None

    with httpx.Client(timeout=120.0, follow_redirects=True) as client:
        try:
            oe = client.get(
                "https://www.youtube.com/oembed",
                params={"url": watch_url, "format": "json"},
                timeout=15.0,
            )
            if oe.is_success:
                oe_data = oe.json()
                if isinstance(oe_data, dict):
                    yt_title = clean_caption_text(oe_data.get("title") or "")
                    if oe_data.get("author_name"):
                        yt_author = normalize_username(oe_data["author_name"], url)
                    thumb_url = oe_data.get("thumbnail_url") or f"https://i.ytimg.com/vi/{yt_id}/hqdefault.jpg"
                    t_resp = client.get(thumb_url, timeout=20.0)
                    if t_resp.is_success and t_resp.content:
                        thumb_bytes = t_resp.content
        except Exception:
            pass

        video_bytes = None
        last_error = "YouTube download failed."

        for quality in ("720", "360"):
            start_resp = client.get(
                "https://youtube-info-download-api.p.rapidapi.com/ajax/download.php",
                headers=rapid_headers,
                params={"format": quality, "url": watch_url},
                timeout=30.0,
            )
            if not start_resp.is_success:
                last_error = f"RapidAPI error ({start_resp.status_code}): {start_resp.text[:200]}"
                continue

            start_data = start_resp.json()
            if not isinstance(start_data, dict):
                last_error = "RapidAPI invalid response."
                continue

            if not yt_title:
                info_block = start_data.get("info") if isinstance(start_data.get("info"), dict) else {}
                yt_title = clean_caption_text(info_block.get("title") or start_data.get("title") or "")

            progress_url = (start_data.get("progress_url") or "").strip()
            if not progress_url:
                last_error = f"RapidAPI ne progress_url nahi diya: {start_data}"
                continue

            download_url = ""
            for _ in range(45):
                time.sleep(2)
                p_resp = client.get(progress_url, timeout=20.0)
                if not p_resp.is_success:
                    continue
                p_data = p_resp.json()
                if not isinstance(p_data, dict):
                    continue
                prog = int(p_data.get("progress") or 0)
                success = p_data.get("success")

                if prog >= 1000:
                    if str(success) in ("1", "True", "true") and p_data.get("download_url"):
                        download_url = p_data["download_url"]
                    else:
                        last_error = p_data.get("text") or "Video conversion failed on API server."
                    break

            if not download_url:
                continue

            v_resp = client.get(download_url, timeout=120.0)
            if v_resp.is_success and len(v_resp.content) > 50_000:
                if len(v_resp.content) <= 48_000_000:
                    video_bytes = v_resp.content
                    break
                else:
                    last_error = "Video 48MB se badi hai, lower quality try kar rahe hain..."
                    continue

        if not video_bytes:
            raise RuntimeError(last_error)

    if not thumb_bytes:
        ffmpeg_exe = get_ffmpeg_path()
        if ffmpeg_exe:
            with tempfile.TemporaryDirectory() as tmpdir:
                v_path = os.path.join(tmpdir, "yt.mp4")
                t_path = os.path.join(tmpdir, "thumb.jpg")
                with open(v_path, "wb") as f:
                    f.write(video_bytes)
                thumb_bytes = extract_video_thumbnail(ffmpeg_exe, v_path, t_path)

    return video_bytes, thumb_bytes, "jpg", yt_title, yt_author


def download_reel_media(url: str) -> tuple[bytes, bytes | None, str, str, str]:
    with tempfile.TemporaryDirectory() as tmpdir:
        output_template = os.path.join(tmpdir, "reel.%(ext)s")
        ffmpeg_exe = get_ffmpeg_path()

        parsed = urlparse(url)
        host = (parsed.netloc or "").lower()
        is_instagram = "instagram.com" in host
        is_ig_story = is_instagram and "/stories/" in (parsed.path or "").lower()
        is_facebook = any(d in host for d in ("facebook.com", "fb.watch", "fb.com"))
        is_youtube = any(d in host for d in ("youtube.com", "youtu.be"))

        if is_ig_story and not IG_COOKIES_B64:
            raise RuntimeError("Instagram Story download karne ke liye Render mein IG_COOKIES_B64 set hona zaroori hai.")

        cmd = [
            "yt-dlp",
            "--no-playlist",
            "--no-warnings",
            "--user-agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
            "--write-thumbnail",
            "--write-info-json",
            "--convert-thumbnails",
            "jpg",
            "-f",
            "best[ext=mp4]/bestvideo[ext=mp4]+bestaudio[ext=m4a]/bestvideo+bestaudio/best",
            "--merge-output-format",
            "mp4",
            "-o",
            output_template,
        ]

        if ffmpeg_exe:
            cmd.extend(["--ffmpeg-location", ffmpeg_exe])

        active_cookies_b64 = (
            IG_COOKIES_B64 if is_instagram
            else (FB_COOKIES_B64 if is_facebook else (YT_COOKIES_B64 if is_youtube else ""))
        )

        if active_cookies_b64:
            try:
                cookie_bytes = base64.b64decode(active_cookies_b64)
                cookies_path = os.path.join(tmpdir, "cookies.txt")
                with open(cookies_path, "wb") as cf:
                    cf.write(cookie_bytes)
                cmd.extend(["--cookies", cookies_path])
            except Exception as exc:
                print(f"[COOKIES WARNING] Failed to decode cookies: {exc}")

        cmd.append(url)
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120)

        video_bytes = None
        thumb_bytes = None
        thumb_path = None
        thumb_ext = "jpg"
        caption_context = ""
        raw_username = ""

        files_in_dir = os.listdir(tmpdir)
        video_candidates = [
            f for f in files_in_dir
            if f.lower().endswith((".mp4", ".webm", ".mkv", ".mov", ".m4v"))
            and not f.lower().endswith(".part")
        ]
        video_candidates.sort(
            key=lambda name: os.path.getsize(os.path.join(tmpdir, name)),
            reverse=True,
        )

        if video_candidates:
            chosen_path = os.path.join(tmpdir, video_candidates[0])
            print(f"[MEDIA STREAMS] {video_candidates[0]}: {inspect_media_streams(ffmpeg_exe, chosen_path)}")
            with open(chosen_path, "rb") as vf:
                video_bytes = vf.read()

        for fname in files_in_dir:
            fpath = os.path.join(tmpdir, fname)
            if not os.path.isfile(fpath):
                continue
            lower = fname.lower()
            if lower.endswith((".jpg", ".jpeg", ".png", ".webp")) and thumb_bytes is None:
                thumb_path = fpath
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
                    if not isinstance(info, dict):
                        info = {}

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

        if not video_bytes and thumb_path and ffmpeg_exe:
            out_mp4 = os.path.join(tmpdir, "photo_story.mp4")
            video_bytes = convert_image_to_mp4(ffmpeg_exe, thumb_path, out_mp4, duration=5)

        if not video_bytes:
            err_msg = (proc.stderr or proc.stdout or "yt-dlp failed").strip()
            if is_ig_story:
                raise RuntimeError(f"Story download nahi ho saki (cookies expire ya story 24h se purani ho sakti hai): {err_msg}")
            raise RuntimeError(f"Reel download error: {err_msg}")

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

    if not isinstance(payload, dict) or not resp.is_success or not payload.get("ok"):
        raise RuntimeError(f"Telegram upload failed: {payload}")

    result = payload.get("result") if isinstance(payload.get("result"), dict) else {}
    message_id = result["message_id"]
    video_obj = (
        result.get("video")
        or result.get("animation")
        or result.get("document")
        or {}
    )
    if not isinstance(video_obj, dict):
        video_obj = {}
    file_id = video_obj.get("file_id")
    return build_telegram_link(TELEGRAM_CHANNEL_ID, message_id), file_id


def normalize_category_label(raw_cat: str | None, fallback: str = "General") -> str:
    cleaned = re.sub(r"\s+", " ", (raw_cat or "").strip())
    if not cleaned:
        return fallback
    return (cleaned[0].upper() + cleaned[1:])[:40]


def build_manual_title_and_category(
    custom_title: str | None,
    custom_category: str | None,
    context_text: str,
    ig_username: str,
) -> tuple[str, str]:
    clean_title = (custom_title or "").strip()
    if not clean_title:
        clean_title = context_text[:65].strip() if context_text else f"Reel by {ig_username}"

    clean_cat = normalize_category_label(custom_category, "General")
    return clean_title[:80], clean_cat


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
    if not isinstance(payload, dict) or not resp.is_success or not payload.get("ok"):
        raise RuntimeError(f"Telegram getFile failed: {payload}")
    res_obj = payload.get("result") if isinstance(payload.get("result"), dict) else {}
    file_path = res_obj.get("file_path")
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


# ==================== YOUTUBE WEBSUB (INSTANT PUSH WEBHOOK) ====================
def subscribe_youtube_websub(channel_id: str) -> None:
    if not channel_id or not PUBLIC_BACKEND_URL:
        return
    callback_url = f"{PUBLIC_BACKEND_URL}/api/webhooks/youtube"
    topic_url = f"https://www.youtube.com/xml/feeds/videos.xml?channel_id={channel_id}"
    try:
        with httpx.Client(timeout=15.0) as client:
            client.post(
                "https://pubsubhubbub.appspot.com/subscribe",
                data={
                    "hub.callback": callback_url,
                    "hub.topic": topic_url,
                    "hub.verify": "async",
                    "hub.mode": "subscribe",
                    "hub.lease_seconds": "864000",
                },
            )
    except Exception as exc:
        print(f"[YT WEBSUB SUBSCRIBE WARNING] {channel_id}: {exc}")


# ==================== AUTO-UPLOAD FOLLOWED CREATORS HELPERS ====================
def parse_creator_input(platform: str, raw_input: str) -> tuple[str, str, str]:
    plat = platform.strip().lower()
    val = raw_input.strip()
    if not val:
        raise ValueError("Creator username ya URL likhein.")

    if plat == "instagram":
        handle = val
        if "instagram.com" in val.lower():
            parsed = urlparse(val if val.startswith("http") else f"https://{val}")
            parts = [p for p in parsed.path.split("/") if p]
            if not parts:
                raise ValueError("Valid Instagram profile URL ya @username daalein.")
            handle = parts[0]
        clean_handle = handle.lstrip("@").split("?")[0].strip().strip("/")
        if not clean_handle or clean_handle.lower() in {"reel", "reels", "p", "stories", "explore"}:
            raise ValueError("Valid Instagram creator @username daalein.")
        return f"@{clean_handle}", f"https://www.instagram.com/{clean_handle}/reels/", ""

    if plat == "youtube":
        channel_id = ""
        m_uc = re.search(r"(UC[A-Za-z0-9_-]{22})", val)
        if m_uc:
            channel_id = m_uc.group(1)

        if "youtube.com" in val.lower() or "youtu.be" in val.lower():
            target_url = val if val.startswith("http") else f"https://{val}"
            parsed = urlparse(target_url)
            parts = [p for p in parsed.path.split("/") if p]
            handle = parts[0] if parts else "youtube_creator"
        else:
            clean_h = val.lstrip("@").strip()
            handle = f"@{clean_h}"
            target_url = f"https://www.youtube.com/{handle}"

        if not channel_id:
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
                "Accept-Language": "en-US,en;q=0.9",
            }
            with httpx.Client(timeout=20.0, follow_redirects=True) as client:
                resp = client.get(target_url, headers=headers)
                if resp.is_success:
                    html = resp.text
                    id_match = re.search(
                        r'(?:"channelId"|"externalId"|data-channel-external-id)\s*[:=]\s*"(UC[A-Za-z0-9_-]{22})"',
                        html,
                    )
                    if id_match:
                        channel_id = id_match.group(1)
                    title_match = re.search(r'<meta\s+property="og:title"\s+content="([^"]+)"', html)
                    if title_match and not handle.startswith("@"):
                        handle = title_match.group(1).strip()

        if not channel_id:
            raise ValueError("YouTube channel nahi mila. Sahi @handle ya channel link check karein.")

        display_handle = handle if handle.startswith("@") else f"@{re.sub(r'[^a-zA-Z0-9_.-]', '', handle)}"
        return display_handle, f"https://www.youtube.com/channel/{channel_id}/shorts", channel_id

    raise ValueError("Platform sirf 'instagram' ya 'youtube' hona chahiye.")


def fetch_instagram_latest_reels(creator_handle: str, limit: int = 4) -> list[dict]:
    if not IG_COOKIES_B64:
        raise RuntimeError("Instagram auto-upload ke liye Render Environment mein IG_COOKIES_B64 zaroori hai.")

    clean_user = creator_handle.lstrip("@").strip()
    cookie_header, cookie_map = parse_netscape_cookies_b64(IG_COOKIES_B64)
    results: list[dict] = []
    seen_codes: set[str] = set()
    api_error_note = ""

    if cookie_header:
        ig_headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9",
            "x-ig-app-id": "936619743392459",
            "x-csrftoken": cookie_map.get("csrftoken", ""),
            "x-requested-with": "XMLHttpRequest",
            "Referer": f"https://www.instagram.com/{clean_user}/reels/",
            "Cookie": cookie_header,
        }

        try:
            with httpx.Client(timeout=25.0, follow_redirects=True) as client:
                prof_resp = client.get(
                    "https://www.instagram.com/api/v1/users/web_profile_info/",
                    params={"username": clean_user},
                    headers=ig_headers,
                )
                if prof_resp.is_success and "application/json" in (prof_resp.headers.get("content-type") or ""):
                    prof_json = prof_resp.json()
                    if isinstance(prof_json, dict):
                        data_obj = prof_json.get("data") if isinstance(prof_json.get("data"), dict) else {}
                        user_obj = data_obj.get("user") if isinstance(data_obj.get("user"), dict) else {}

                        clips_edges = (
                            (user_obj.get("edge_felix_video_timeline") or {}).get("edges")
                            if isinstance(user_obj.get("edge_felix_video_timeline"), dict)
                            else []
                        ) or []
                        timeline_edges = (
                            (user_obj.get("edge_owner_to_timeline_media") or {}).get("edges")
                            if isinstance(user_obj.get("edge_owner_to_timeline_media"), dict)
                            else []
                        ) or []

                        for edge in [*clips_edges, *timeline_edges]:
                            if len(results) >= limit:
                                break
                            if not isinstance(edge, dict):
                                continue
                            node = edge.get("node") if isinstance(edge.get("node"), dict) else {}
                            is_vid = bool(
                                node.get("is_video")
                                or node.get("product_type") == "clips"
                                or node.get("__typename") == "GraphVideo"
                            )
                            code = (node.get("shortcode") or "").strip()
                            if not is_vid or not code or code in seen_codes:
                                continue
                            seen_codes.add(code)

                            cap_text = ""
                            cap_edges = (
                                (node.get("edge_media_to_caption") or {}).get("edges")
                                if isinstance(node.get("edge_media_to_caption"), dict)
                                else []
                            ) or []
                            if cap_edges and isinstance(cap_edges[0], dict):
                                cap_node = cap_edges[0].get("node") if isinstance(cap_edges[0].get("node"), dict) else {}
                                cap_text = clean_caption_text(cap_node.get("text") or "")

                            results.append({
                                "url": f"https://www.instagram.com/reel/{code}/",
                                "title": cap_text,
                            })
                else:
                    api_error_note = f"IG profile API status {prof_resp.status_code}"

                if not results:
                    feed_resp = client.get(
                        f"https://www.instagram.com/api/v1/feed/user/{clean_user}/username/",
                        params={"count": "8"},
                        headers=ig_headers,
                    )
                    if feed_resp.is_success and "application/json" in (feed_resp.headers.get("content-type") or ""):
                        feed_json = feed_resp.json()
                        if isinstance(feed_json, dict):
                            items = feed_json.get("items") or []
                            for item in items:
                                if len(results) >= limit:
                                    break
                                if not isinstance(item, dict):
                                    continue
                                is_vid = item.get("media_type") == 2 or item.get("product_type") == "clips"
                                code = (item.get("code") or "").strip()
                                if not is_vid or not code or code in seen_codes:
                                    continue
                                seen_codes.add(code)
                                cap_obj = item.get("caption") if isinstance(item.get("caption"), dict) else {}
                                results.append({
                                    "url": f"https://www.instagram.com/reel/{code}/",
                                    "title": clean_caption_text(cap_obj.get("text") or ""),
                                })
        except Exception as exc:
            api_error_note = str(exc)

    if results:
        return results[:limit]

    with tempfile.TemporaryDirectory() as tmpdir:
        cookie_bytes = base64.b64decode(IG_COOKIES_B64)
        cookies_path = os.path.join(tmpdir, "cookies.txt")
        with open(cookies_path, "wb") as cf:
            cf.write(cookie_bytes)

        for target_page in (
            f"https://www.instagram.com/{clean_user}/reels/",
            f"https://www.instagram.com/{clean_user}/",
        ):
            cmd = [
                "yt-dlp",
                "--playlist-end",
                str(limit),
                "--skip-download",
                "--dump-json",
                "--ignore-errors",
                "--no-warnings",
                "--user-agent",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
                "--cookies",
                cookies_path,
                target_page,
            ]
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=75)
            for line in (proc.stdout or "").splitlines():
                line = line.strip()
                if not line or line == "null" or not line.startswith("{"):
                    continue
                try:
                    entry = json.loads(line)
                except Exception:
                    continue
                if not isinstance(entry, dict):
                    continue
                raw_link = (entry.get("webpage_url") or entry.get("url") or "").strip()
                code = (entry.get("id") or "").strip()
                if raw_link and raw_link.startswith("http"):
                    full_url = canonicalize_ig_url(raw_link)
                elif code:
                    full_url = f"https://www.instagram.com/reel/{code}/"
                else:
                    continue

                if "/reel/" not in full_url and "/p/" not in full_url:
                    continue
                norm_code = full_url.rstrip("/").split("/")[-1]
                if norm_code in seen_codes:
                    continue
                seen_codes.add(norm_code)
                results.append({
                    "url": full_url,
                    "title": clean_caption_text(entry.get("description") or entry.get("title") or ""),
                })
                if len(results) >= limit:
                    break

            if results:
                break

    if not results and api_error_note:
        raise RuntimeError(
            f"@{clean_user} ki reels scan nahi ho sakin ({api_error_note}). Check karein ki account public ho ya IG_COOKIES_B64 valid ho."
        )

    return results[:limit]


def fetch_youtube_latest_videos(channel_id: str, limit: int = 4) -> list[dict]:
    if not channel_id:
        raise RuntimeError("YouTube channel_id missing hai.")
    rss_url = f"https://www.youtube.com/feeds/videos.xml?channel_id={channel_id}"
    with httpx.Client(timeout=20.0, follow_redirects=True) as client:
        resp = client.get(rss_url)
        resp.raise_for_status()

    root = ET.fromstring(resp.text)
    ns = {
        "atom": "http://www.w3.org/2005/Atom",
        "yt": "http://www.youtube.com/xml/schemas/2015",
    }
    items = []
    for entry in root.findall("atom:entry", ns)[:limit]:
        vid_el = entry.find("yt:videoId", ns)
        title_el = entry.find("atom:title", ns)
        if vid_el is not None and vid_el.text:
            vid_id = vid_el.text.strip()
            items.append({
                "video_id": vid_id,
                "url": f"https://www.youtube.com/shorts/{vid_id}",
                "watch_url": f"https://www.youtube.com/watch?v={vid_id}",
                "title": clean_caption_text(title_el.text if title_el is not None else ""),
            })
    return items


def save_single_auto_reel(
    user_uuid: str,
    platform: str,
    creator_handle: str,
    category: str,
    item: dict,
) -> dict:
    if platform == "youtube":
        yt_id = item["video_id"]
        canonical_url = item["url"]
        existing = (
            supabase.table("user_reels")
            .select("id")
            .eq("user_id", user_uuid)
            .in_(
                "source_url",
                [
                    f"https://www.youtube.com/shorts/{yt_id}",
                    f"https://www.youtube.com/watch?v={yt_id}",
                    f"https://youtu.be/{yt_id}",
                ],
            )
            .limit(1)
            .execute()
            .data
            or []
        )
        if existing:
            return existing[0]

        video_bytes, thumb_bytes, thumb_ext, caption_context, detected_author = download_youtube_via_rapidapi(
            item["watch_url"], yt_id
        )
        final_creator = creator_handle if creator_handle.startswith("@") else detected_author
    else:
        canonical_url = canonicalize_ig_url(item["url"])
        existing = (
            supabase.table("user_reels")
            .select("id")
            .eq("user_id", user_uuid)
            .eq("source_url", canonical_url)
            .limit(1)
            .execute()
            .data
            or []
        )
        if existing:
            return existing[0]

        video_bytes, thumb_bytes, thumb_ext, caption_context, detected_author = download_reel_media(canonical_url)
        final_creator = creator_handle if creator_handle.startswith("@") else detected_author

    reel_title, clean_cat = build_manual_title_and_category(
        custom_title=item.get("title") or None,
        custom_category=category,
        context_text=caption_context,
        ig_username=final_creator,
    )
    thumbnail_url = upload_thumbnail_to_supabase(thumb_bytes, thumb_ext, user_uuid)

    tg_caption = (
        f"{reel_title}\n"
        f"Category: {clean_cat}\n"
        f"Creator: {final_creator} (Live Auto-Sync)\n"
        f"Source: {canonical_url}"
    )
    telegram_link, tg_file_id = send_video_to_telegram(video_bytes, tg_caption)
    del video_bytes, thumb_bytes
    gc.collect()

    row = {
        "user_id": user_uuid,
        "video_url": telegram_link,
        "tg_file_id": tg_file_id,
        "thumbnail_url": thumbnail_url,
        "ai_title": reel_title,
        "category": clean_cat,
        "ig_username": final_creator,
        "source_url": canonical_url,
    }
    res = supabase.table("user_reels").insert(row).execute()
    inserted = res.data if isinstance(res.data, list) and res.data else [row]
    return inserted[0]


def run_creators_auto_sync(
    user_uuid: str | None = None,
    creator_id: str | None = None,
    max_per_creator: int = 2,
) -> dict:
    query = supabase.table("followed_creators").select("*")
    if creator_id:
        query = query.eq("id", creator_id)
    else:
        query = query.eq("auto_upload", True)
        if user_uuid:
            query = query.eq("user_id", user_uuid)

    raw_creators = query.execute().data
    creators = [c for c in (raw_creators or []) if isinstance(c, dict)]
    if not creators:
        return {"status": "ok", "checked_creators": 0, "uploaded_count": 0, "details": []}

    total_uploaded = 0
    details = []

    for creator in creators:
        c_id = creator["id"]
        c_user = creator["user_id"]
        platform = (creator.get("platform") or "").lower()
        handle = creator.get("creator_handle") or "@creator"
        category = normalize_category_label(creator.get("category"), "General")

        existing_res = (
            supabase.table("user_reels")
            .select("source_url")
            .eq("user_id", c_user)
            .execute()
        )
        existing_urls = {
            (r.get("source_url") or "").strip().rstrip("/").lower()
            for r in (existing_res.data or [])
            if isinstance(r, dict) and r.get("source_url")
        }

        uploaded_for_creator = 0
        latest_title_saved = creator.get("last_synced_title") or ""
        error_msg = ""

        try:
            if platform == "instagram":
                candidates = fetch_instagram_latest_reels(handle, limit=4)
                for item in candidates:
                    if uploaded_for_creator >= max_per_creator:
                        break
                    norm = item["url"].strip().rstrip("/").lower()
                    if norm in existing_urls:
                        continue
                    saved_row = save_single_auto_reel(c_user, "instagram", handle, category, item)
                    existing_urls.add(norm)
                    uploaded_for_creator += 1
                    total_uploaded += 1
                    latest_title_saved = saved_row.get("ai_title") or latest_title_saved

            elif platform == "youtube":
                candidates = fetch_youtube_latest_videos(creator.get("channel_id") or "", limit=4)
                for item in candidates:
                    if uploaded_for_creator >= max_per_creator:
                        break
                    vid_id = item["video_id"]
                    yt_variants = {
                        f"https://www.youtube.com/shorts/{vid_id}".lower(),
                        f"https://www.youtube.com/watch?v={vid_id}".lower(),
                        f"https://youtu.be/{vid_id}".lower(),
                    }
                    if any(v in existing_urls for v in yt_variants):
                        continue
                    saved_row = save_single_auto_reel(c_user, "youtube", handle, category, item)
                    existing_urls.update(yt_variants)
                    uploaded_for_creator += 1
                    total_uploaded += 1
                    latest_title_saved = saved_row.get("ai_title") or latest_title_saved

        except Exception as exc:
            error_msg = str(exc)

        try:
            supabase.table("followed_creators").update({
                "last_checked_at": datetime.now(timezone.utc).isoformat(),
                "last_synced_title": latest_title_saved,
            }).eq("id", c_id).execute()
        except Exception:
            pass

        details.append({
            "id": c_id,
            "platform": platform,
            "creator_handle": handle,
            "category": category,
            "uploaded": uploaded_for_creator,
            "error": error_msg or None,
        })

    return {
        "status": "ok",
        "checked_creators": len(creators),
        "uploaded_count": total_uploaded,
        "details": details,
    }


def _run_cron_sync_safe():
    global _cron_sync_running
    if _cron_sync_running:
        return
    _cron_sync_running = True
    try:
        res = run_creators_auto_sync(user_uuid=None, creator_id=None, max_per_creator=2)
        if res.get("uploaded_count", 0) > 0:
            print(f"[LIVE SYNC UPLOADED] {res}")
    except Exception as exc:
        print(f"[LIVE SYNC ERROR] {exc}")
    finally:
        _cron_sync_running = False


async def _live_creators_watcher_loop():
    await asyncio.sleep(10)
    # Subscribe all active YouTube creators to instant WebSub push
    try:
        yt_rows = (
            supabase.table("followed_creators")
            .select("channel_id")
            .eq("platform", "youtube")
            .eq("auto_upload", True)
            .execute()
            .data
            or []
        )
        for row in yt_rows:
            cid = (row.get("channel_id") or "").strip()
            if cid:
                await asyncio.to_thread(subscribe_youtube_websub, cid)
    except Exception:
        pass

    while True:
        await asyncio.to_thread(_run_cron_sync_safe)
        await asyncio.sleep(LIVE_POLL_INTERVAL_SECONDS)


@app.on_event("startup")
async def start_live_watcher():
    asyncio.create_task(_live_creators_watcher_loop())


@app.get("/")
def health():
    return {"status": "ok", "live_watcher": True, "interval_sec": LIVE_POLL_INTERVAL_SECONDS}


# ==================== YOUTUBE INSTANT PUSH WEBHOOK ====================
@app.get("/api/webhooks/youtube")
def verify_youtube_websub(request: Request):
    challenge = request.query_params.get("hub.challenge")
    if challenge:
        return PlainTextResponse(content=challenge, status_code=200)
    return PlainTextResponse(content="ok", status_code=200)


@app.post("/api/webhooks/youtube")
async def receive_youtube_websub_push(request: Request, background_tasks: BackgroundTasks):
    raw_body = await request.body()
    if not raw_body:
        return PlainTextResponse(content="empty", status_code=200)

    try:
        root = ET.fromstring(raw_body)
        ns = {
            "atom": "http://www.w3.org/2005/Atom",
            "yt": "http://www.youtube.com/xml/schemas/2015",
        }
        entries = root.findall("atom:entry", ns) or root.findall(".//{http://www.w3.org/2005/Atom}entry")
        for entry in entries:
            vid_el = entry.find("yt:videoId", ns)
            if vid_el is None:
                vid_el = entry.find(".//{http://www.youtube.com/xml/schemas/2015}videoId")
            ch_el = entry.find("yt:channelId", ns)
            if ch_el is None:
                ch_el = entry.find(".//{http://www.youtube.com/xml/schemas/2015}channelId")
            title_el = entry.find("atom:title", ns)
            if title_el is None:
                title_el = entry.find(".//{http://www.w3.org/2005/Atom}title")

            vid_id = (vid_el.text or "").strip() if vid_el is not None and vid_el.text else ""
            ch_id = (ch_el.text or "").strip() if ch_el is not None and ch_el.text else ""
            title_txt = clean_caption_text(title_el.text if title_el is not None and title_el.text else "")

            if not vid_id or not ch_id:
                continue

            matching_creators = (
                supabase.table("followed_creators")
                .select("*")
                .eq("platform", "youtube")
                .eq("channel_id", ch_id)
                .eq("auto_upload", True)
                .execute()
                .data
                or []
            )
            for cr in matching_creators:
                item = {
                    "video_id": vid_id,
                    "url": f"https://www.youtube.com/shorts/{vid_id}",
                    "watch_url": f"https://www.youtube.com/watch?v={vid_id}",
                    "title": title_txt,
                }
                background_tasks.add_task(
                    save_single_auto_reel,
                    cr["user_id"],
                    "youtube",
                    cr.get("creator_handle") or "@youtube_creator",
                    normalize_category_label(cr.get("category"), "General"),
                    item,
                )
    except Exception as exc:
        print(f"[YT WEBSUB PARSE ERROR] {exc}")

    return PlainTextResponse(content="accepted", status_code=200)


@app.get("/api/creators")
def list_followed_creators(user_id: str | None = None):
    user_uuid = resolve_user_uuid(user_id)
    try:
        res = (
            supabase.table("followed_creators")
            .select("*")
            .eq("user_id", user_uuid)
            .order("created_at", desc=True)
            .execute()
        )
        return {"status": "ok", "data": res.data or []}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Creators fetch failed: {str(e)}")


@app.post("/api/creators")
def add_followed_creator(payload: FollowedCreatorCreateRequest, background_tasks: BackgroundTasks):
    user_uuid = resolve_user_uuid(payload.user_id)
    clean_cat = normalize_category_label(payload.category, "General")

    try:
        handle, creator_url, channel_id = parse_creator_input(payload.platform, payload.handle_or_url)
        plat = payload.platform.strip().lower()

        existing = (
            supabase.table("followed_creators")
            .select("*")
            .eq("user_id", user_uuid)
            .eq("platform", plat)
            .ilike("creator_handle", handle)
            .limit(1)
            .execute()
            .data or []
        )

        if existing:
            row_id = existing[0]["id"]
            updated = (
                supabase.table("followed_creators")
                .update({
                    "category": clean_cat,
                    "auto_upload": payload.auto_upload,
                    "creator_url": creator_url,
                    "channel_id": channel_id or existing[0].get("channel_id") or "",
                })
                .eq("id", row_id)
                .execute()
                .data or existing
            )
            creator_row = updated[0]
        else:
            inserted = (
                supabase.table("followed_creators")
                .insert({
                    "user_id": user_uuid,
                    "platform": plat,
                    "creator_handle": handle,
                    "creator_url": creator_url,
                    "channel_id": channel_id,
                    "category": clean_cat,
                    "auto_upload": payload.auto_upload,
                })
                .execute()
                .data or []
            )
            creator_row = inserted[0]

        if plat == "youtube" and channel_id and payload.auto_upload:
            background_tasks.add_task(subscribe_youtube_websub, channel_id)

        sync_result = None
        if payload.sync_now and payload.auto_upload:
            sync_result = run_creators_auto_sync(
                user_uuid=user_uuid,
                creator_id=creator_row["id"],
                max_per_creator=1,
            )

        return {
            "status": "ok",
            "creator": creator_row,
            "sync": sync_result,
        }
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Creator save failed: {str(e)}")


@app.patch("/api/creators/{creator_id}")
def update_followed_creator(creator_id: str, payload: FollowedCreatorUpdateRequest):
    updates = {}
    if payload.auto_upload is not None:
        updates["auto_upload"] = bool(payload.auto_upload)
    if payload.category is not None:
        clean_cat = normalize_category_label(payload.category, "")
        if not clean_cat:
            raise HTTPException(status_code=400, detail="Category empty nahi ho sakti.")
        updates["category"] = clean_cat

    if not updates:
        raise HTTPException(status_code=400, detail="Koi update field nahi diya gaya.")

    try:
        res = (
            supabase.table("followed_creators")
            .update(updates)
            .eq("id", creator_id)
            .execute()
        )
        return {"status": "ok", "data": res.data or []}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Creator update failed: {str(e)}")


@app.delete("/api/creators/{creator_id}")
def delete_followed_creator(creator_id: str, user_id: str | None = None):
    try:
        supabase.table("followed_creators").delete().eq("id", creator_id).execute()
        return {"status": "ok", "deleted_id": creator_id}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Creator delete failed: {str(e)}")


@app.post("/api/creators/sync")
def sync_creators_endpoint(payload: SyncCreatorsRequest):
    user_uuid = resolve_user_uuid(payload.user_id) if not payload.creator_id else None
    try:
        return run_creators_auto_sync(
            user_uuid=user_uuid,
            creator_id=payload.creator_id,
            max_per_creator=2,
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Auto-sync failed: {str(e)}")


@app.api_route("/api/cron/sync-creators", methods=["GET", "POST"])
def cron_sync_all_creators(background_tasks: BackgroundTasks):
    if _cron_sync_running:
        return {"status": "already_running", "message": "Creator sync pehle se chal raha hai."}
    background_tasks.add_task(_run_cron_sync_safe)
    return {"status": "started", "message": "Live creator sync start ho gaya hai."}


@app.post("/api/reels/process")
def process_reel(payload: ReelRequest):
    url = payload.url.strip()
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Invalid URL")

    user_uuid = resolve_user_uuid(payload.user_id)
    canonical_url = canonicalize_ig_url(url)
    yt_id = extract_youtube_id(url)

    try:
        dupe_urls = [url, canonical_url]
        if yt_id:
            dupe_urls.extend([
                f"https://www.youtube.com/shorts/{yt_id}",
                f"https://www.youtube.com/watch?v={yt_id}",
                f"https://youtu.be/{yt_id}",
            ])

        existing_dupe = (
            supabase.table("user_reels")
            .select("id, ai_title, category, video_url, thumbnail_url, source_url")
            .eq("user_id", user_uuid)
            .in_("source_url", list(set(dupe_urls)))
            .limit(1)
            .execute()
        )
        if existing_dupe.data:
            existing_row = existing_dupe.data[0]
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "duplicate_reel",
                    "message": f"Yeh reel/video pehle se '{existing_row.get('category')}' category mein saved hai.",
                    "existing": existing_row,
                },
            )

        if yt_id:
            video_bytes, thumb_bytes, thumb_ext, caption_context, ig_username = download_youtube_via_rapidapi(url, yt_id)
        else:
            video_bytes, thumb_bytes, thumb_ext, caption_context, ig_username = download_reel_media(url)

        reel_title, category = build_manual_title_and_category(
            custom_title=payload.title,
            custom_category=payload.category,
            context_text=caption_context,
            ig_username=ig_username,
        )
        thumbnail_url = upload_thumbnail_to_supabase(thumb_bytes, thumb_ext, user_uuid)

        tg_caption = (
            f"{reel_title}\n"
            f"Category: {category}\n"
            f"Creator: {ig_username}\n"
            f"Source: {canonical_url}"
        )
        telegram_link, tg_file_id = send_video_to_telegram(video_bytes, tg_caption)
        del video_bytes, thumb_bytes
        gc.collect()

        row = {
            "user_id": user_uuid,
            "video_url": telegram_link,
            "tg_file_id": tg_file_id,
            "thumbnail_url": thumbnail_url,
            "ai_title": reel_title,
            "category": category,
            "ig_username": ig_username,
            "source_url": canonical_url,
        }
        res = supabase.table("user_reels").insert(row).execute()
        return {
            "status": "ok",
            "telegram_url": telegram_link,
            "tg_file_id": tg_file_id,
            "thumbnail_url": thumbnail_url,
            "ig_username": ig_username,
            "source_url": canonical_url,
            "data": res.data,
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Processing failed: {str(e)}")


@app.post("/api/reels/upload")
async def upload_reel_file(
    file: UploadFile = File(...),
    user_id: str | None = Form(None),
    title: str | None = Form(None),
    category: str | None = Form(None),
    creator: str | None = Form(None),
):
    user_uuid = resolve_user_uuid(user_id)
    filename = (file.filename or "upload.mp4").strip()
    content_type = (file.content_type or "").lower()
    ext = os.path.splitext(filename)[1].lower()

    is_image = content_type.startswith("image/") or ext in {".jpg", ".jpeg", ".png", ".webp"}
    is_video = content_type.startswith("video/") or ext in {".mp4", ".mov", ".webm", ".mkv", ".m4v"}

    if not is_image and not is_video:
        raise HTTPException(status_code=400, detail="Sirf Video ya Image file upload karein.")

    raw_bytes = await file.read()
    if not raw_bytes:
        raise HTTPException(status_code=400, detail="Empty file.")

    try:
        ffmpeg_exe = get_ffmpeg_path()
        video_bytes = None
        thumb_bytes = None
        thumb_ext = "jpg"

        with tempfile.TemporaryDirectory() as tmpdir:
            in_path = os.path.join(tmpdir, f"input{ext or ('.jpg' if is_image else '.mp4')}")
            with open(in_path, "wb") as f:
                f.write(raw_bytes)

            if is_image:
                thumb_bytes = raw_bytes
                thumb_ext = "png" if ext == ".png" else ("webp" if ext == ".webp" else "jpg")
                if not ffmpeg_exe:
                    raise RuntimeError("Photo ko video banane ke liye ffmpeg available nahi hai.")
                out_mp4 = os.path.join(tmpdir, "photo_story.mp4")
                video_bytes = convert_image_to_mp4(ffmpeg_exe, in_path, out_mp4, duration=5)
            else:
                video_bytes = raw_bytes
                out_thumb = os.path.join(tmpdir, "thumb.jpg")
                thumb_bytes = extract_video_thumbnail(ffmpeg_exe, in_path, out_thumb)

        clean_creator = (creator or "").strip()
        if clean_creator and not clean_creator.startswith("@"):
            clean_creator = f"@{clean_creator}"
        ig_username = clean_creator or "@uploaded_story"

        reel_title = (title or "").strip() or os.path.splitext(filename)[0][:65] or "Uploaded Story"
        clean_cat = normalize_category_label(category, "General")
        thumbnail_url = upload_thumbnail_to_supabase(thumb_bytes, thumb_ext, user_uuid)

        tg_caption = f"{reel_title}\nCategory: {clean_cat}\nCreator: {ig_username}"
        telegram_link, tg_file_id = send_video_to_telegram(video_bytes, tg_caption)
        del video_bytes, thumb_bytes, raw_bytes
        gc.collect()

        row = {
            "user_id": user_uuid,
            "video_url": telegram_link,
            "tg_file_id": tg_file_id,
            "thumbnail_url": thumbnail_url,
            "ai_title": reel_title[:80],
            "category": clean_cat,
            "ig_username": ig_username,
            "source_url": "",
        }
        res = supabase.table("user_reels").insert(row).execute()
        return {"status": "ok", "data": res.data}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Upload failed: {str(e)}")


@app.post("/api/reels/auto-fetch")
def auto_fetch_reel(payload: AutoFetchRequest):
    if not PIXABAY_API_KEY:
        raise HTTPException(
            status_code=400,
            detail="Render Environment mein PIXABAY_API_KEY add karein.",
        )

    user_uuid = resolve_user_uuid(payload.user_id)
    clean_cat = normalize_category_label(payload.category, "General")
    extra_kw = (payload.keyword or "").strip()
    search_query = extra_kw if extra_kw else clean_cat

    try:
        existing_res = (
            supabase.table("user_reels")
            .select("source_url")
            .eq("user_id", user_uuid)
            .execute()
        )
        existing_urls = {
            (r.get("source_url") or "").strip().rstrip("/").lower()
            for r in (existing_res.data or [])
            if isinstance(r, dict) and r.get("source_url")
        }

        with httpx.Client(timeout=60.0, follow_redirects=True) as client:
            search_resp = client.get(
                "https://pixabay.com/api/videos/",
                params={
                    "key": PIXABAY_API_KEY,
                    "q": search_query,
                    "per_page": 25,
                    "page": random.randint(1, 3),
                },
            )
            search_resp.raise_for_status()
            s_json = search_resp.json()
            hits = (s_json.get("hits") if isinstance(s_json, dict) else []) or []

            if not hits:
                search_resp = client.get(
                    "https://pixabay.com/api/videos/",
                    params={
                        "key": PIXABAY_API_KEY,
                        "q": search_query,
                        "per_page": 25,
                        "page": 1,
                    },
                )
                search_resp.raise_for_status()
                s_json = search_resp.json()
                hits = (s_json.get("hits") if isinstance(s_json, dict) else []) or []

            if not hits:
                raise RuntimeError(f"'{search_query}' ke liye koi video nahi mili. Koi doosra keyword try karein.")

            random.shuffle(hits)

            video_bytes = None
            thumb_bytes = None
            chosen_source_url = ""
            chosen_title = ""
            chosen_creator = "@pixabay_creator"

            for item in hits:
                if not isinstance(item, dict):
                    continue
                source_url = (item.get("pageURL") or "").strip()
                if not source_url or source_url.rstrip("/").lower() in existing_urls:
                    continue

                vids = item.get("videos") if isinstance(item.get("videos"), dict) else {}
                chosen_vid = None
                for quality in ("medium", "small", "large", "tiny"):
                    cand = vids.get(quality) if isinstance(vids.get(quality), dict) else {}
                    if cand.get("url") and (cand.get("size") or 0) < 45_000_000:
                        chosen_vid = cand
                        break

                if not chosen_vid:
                    continue

                try:
                    v_resp = client.get(chosen_vid["url"], timeout=60.0)
                    if v_resp.status_code == 200 and 50_000 < len(v_resp.content) < 48_000_000:
                        video_bytes = v_resp.content
                        chosen_source_url = source_url
                        author = (item.get("user") or "creator").strip()
                        handle = re.sub(r"[^a-zA-Z0-9_]", "", author.replace(" ", "_").lower()) or "creator"
                        chosen_creator = f"@{handle}"
                        tags = (item.get("tags") or "").strip()
                        chosen_title = f"{clean_cat} — {tags}"[:75] if tags else f"{clean_cat} by {author}"

                        thumb_url = (chosen_vid.get("thumbnail") or "").strip()
                        if thumb_url:
                            try:
                                t_resp = client.get(thumb_url, timeout=20.0)
                                if t_resp.status_code == 200 and t_resp.content:
                                    thumb_bytes = t_resp.content
                            except Exception:
                                pass
                        break
                except Exception:
                    continue

        if not video_bytes:
            raise RuntimeError(f"'{search_query}' ke liye koi nayi video nahi mili. Dobara try karein.")

        if not thumb_bytes:
            ffmpeg_exe = get_ffmpeg_path()
            if ffmpeg_exe:
                with tempfile.TemporaryDirectory() as tmpdir:
                    v_path = os.path.join(tmpdir, "v.mp4")
                    t_path = os.path.join(tmpdir, "t.jpg")
                    with open(v_path, "wb") as f:
                        f.write(video_bytes)
                    thumb_bytes = extract_video_thumbnail(ffmpeg_exe, v_path, t_path)

        thumbnail_url = upload_thumbnail_to_supabase(thumb_bytes, "jpg", user_uuid)

        tg_caption = (
            f"{chosen_title}\n"
            f"Category: {clean_cat}\n"
            f"Creator: {chosen_creator}\n"
            f"Source: {chosen_source_url}"
        )
        telegram_link, tg_file_id = send_video_to_telegram(video_bytes, tg_caption)
        del video_bytes, thumb_bytes
        gc.collect()

        row = {
            "user_id": user_uuid,
            "video_url": telegram_link,
            "tg_file_id": tg_file_id,
            "thumbnail_url": thumbnail_url,
            "ai_title": chosen_title,
            "category": clean_cat,
            "ig_username": chosen_creator,
            "source_url": chosen_source_url,
        }
        res = supabase.table("user_reels").insert(row).execute()
        return {"status": "ok", "source_url": chosen_source_url, "data": res.data}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Auto-fetch failed: {str(e)}")


@app.patch("/api/reels/{reel_id}/category")
def update_reel_category(reel_id: str, payload: CategoryUpdateRequest):
    new_category = normalize_category_label(payload.category, "")
    if not new_category:
        raise HTTPException(status_code=400, detail="Category cannot be empty")

    try:
        query = supabase.table("user_reels").select("*").eq("id", reel_id)
        if payload.user_id and payload.user_id != "default-user":
            query = query.eq("user_id", resolve_user_uuid(payload.user_id))
        existing = query.execute().data or []
        if not existing:
            raise HTTPException(status_code=404, detail="Reel not found")

        update_query = supabase.table("user_reels").update({"category": new_category}).eq("id", reel_id)
        if payload.user_id and payload.user_id != "default-user":
            update_query = update_query.eq("user_id", resolve_user_uuid(payload.user_id))
        updated = update_query.execute().data or []

        return {
            "status": "ok",
            "id": reel_id,
            "category": new_category,
            "data": updated,
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Category update failed: {str(e)}")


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
    resolved_uid = resolve_user_uuid(user_id)
    try:
        existing = (
            supabase.table("user_reels")
            .select("*")
            .eq("id", reel_id)
            .eq("user_id", resolved_uid)
            .execute()
        )
        rows = existing.data or []
        if not rows:
            raise HTTPException(status_code=404, detail="Reel not found")

        reel_row = rows[0]
        delete_telegram_message_if_possible(reel_row.get("video_url"))

        supabase.table("user_reels").delete().eq("id", reel_id).eq("user_id", resolved_uid).execute()
        return {"status": "ok", "deleted_id": reel_id}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Delete failed: {str(e)}")
