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
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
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
RAPIDAPI_YT_HOST = os.environ.get(
    "RAPIDAPI_YT_HOST", "youtube-info-download-api.p.rapidapi.com"
).strip()
THUMBNAIL_BUCKET = os.environ.get("THUMBNAIL_BUCKET", "reel-thumbnails").strip()
DEFAULT_USER_UUID = os.environ.get(
    "DEFAULT_USER_UUID", "b2e9e0d1-760b-4e83-a617-72e5777eb626"
).strip()

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)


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
            "YouTube video download ke liye Render Environment mein RAPIDAPI_KEY add karein."
        )

    watch_url = f"https://www.youtube.com/watch?v={yt_id}"
    yt_title = ""
    yt_author = "@youtube_creator"
    thumb_url = f"https://i.ytimg.com/vi/{yt_id}/hqdefault.jpg"
    thumb_bytes = None
    video_bytes = None
    last_err = "YouTube MP4 download nahi ho saka."

    headers = {
        "x-rapidapi-host": RAPIDAPI_YT_HOST,
        "x-rapidapi-key": RAPIDAPI_KEY,
    }

    with httpx.Client(timeout=120.0, follow_redirects=True) as client:
        # 1. Official YouTube oEmbed se Title, Creator aur Thumbnail nikal lo
        try:
            oe = client.get(
                "https://www.youtube.com/oembed",
                params={"url": watch_url, "format": "json"},
                timeout=15.0,
            )
            if oe.is_success:
                oe_data = oe.json()
                yt_title = clean_caption_text(oe_data.get("title") or "")
                if oe_data.get("author_name"):
                    yt_author = normalize_username(oe_data["author_name"], url)
                if oe_data.get("thumbnail_url"):
                    thumb_url = oe_data["thumbnail_url"]
        except Exception:
            pass

        # 2. RapidAPI YouTube Info & Download API (720p -> 480p -> 360p fallback for Telegram 50MB limit)
        for fmt in ("720", "480", "360"):
            try:
                init_resp = client.get(
                    f"https://{RAPIDAPI_YT_HOST}/ajax/download.php",
                    headers=headers,
                    params={"url": watch_url, "format": fmt},
                    timeout=30.0,
                )
                if not init_resp.is_success:
                    last_err = f"RapidAPI HTTP {init_resp.status_code}: {init_resp.text[:160]}"
                    continue

                init_data = init_resp.json() or {}
                info_obj = init_data.get("info") or {}
                if not yt_title and info_obj.get("title"):
                    yt_title = clean_caption_text(info_obj["title"])
                if info_obj.get("image"):
                    thumb_url = info_obj["image"]

                download_url = (init_data.get("download_url") or "").strip()
                progress_url = (init_data.get("progress_url") or "").strip()
                job_id = str(init_data.get("id") or "").strip()
                if not progress_url and job_id:
                    progress_url = f"https://p.savenow.to/api/progress?id={job_id}"

                if not download_url and progress_url:
                    for _ in range(45):
                        time.sleep(1.5)
                        p_resp = client.get(progress_url, timeout=20.0)
                        if not p_resp.is_success:
                            continue
                        p_data = p_resp.json() or {}
                        dl = (p_data.get("download_url") or "").strip()
                        if dl:
                            download_url = dl
                            break
                        prog = p_data.get("progress")
                        if prog == 1000 and not dl:
                            last_err = p_data.get("text") or "Conversion failed."
                            break

                if not download_url:
                    last_err = init_data.get("message") or init_data.get("text") or "Download link timeout."
                    continue

                v_resp = client.get(download_url, timeout=120.0)
                if v_resp.status_code != 200 or len(v_resp.content) < 20_000:
                    last_err = f"MP4 file download failed (HTTP {v_resp.status_code})."
                    continue

                # Telegram Bot API 50MB limit check -> agar bada hai toh 480p/360p try karo
                if len(v_resp.content) >= 48_000_000:
                    last_err = f"{fmt}p file 50MB se badi thi, chhoti quality try ki ja rahi hai."
                    continue

                video_bytes = v_resp.content
                break
            except Exception as exc:
                last_err = str(exc)
                continue

        # 3. Thumbnail image download karo
        if video_bytes and thumb_url:
            try:
                t_resp = client.get(thumb_url, timeout=20.0)
                if t_resp.is_success and t_resp.content:
                    thumb_bytes = t_resp.content
            except Exception:
                pass

    if not video_bytes:
        raise RuntimeError(f"YouTube download error: {last_err}")

    if not thumb_bytes:
        ffmpeg_exe = get_ffmpeg_path()
        if ffmpeg_exe:
            with tempfile.TemporaryDirectory() as tmpdir:
                v_path = os.path.join(tmpdir, "yt.mp4")
                t_path = os.path.join(tmpdir, "thumb.jpg")
                with open(v_path, "wb") as vf:
                    vf.write(video_bytes)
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

    if not resp.is_success or not payload.get("ok"):
        raise RuntimeError(f"Telegram upload failed: {payload}")

    result = payload.get("result") or {}
    message_id = result["message_id"]
    video_obj = result.get("video") or result.get("animation") or result.get("document") or {}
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
                    "message": f"Yeh video pehle se '{existing_row.get('category')}' category mein saved hai.",
                    "existing": existing_row,
                },
            )

        # YouTube Shorts/Videos -> RapidAPI MP4 Download -> Telegram Permanent Backup
        if yt_id:
            video_bytes, thumb_bytes, thumb_ext, caption_context, ig_username = (
                download_youtube_via_rapidapi(url, yt_id)
            )
        else:
            video_bytes, thumb_bytes, thumb_ext, caption_context, ig_username = (
                download_reel_media(url)
            )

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
            if r.get("source_url")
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
            hits = (search_resp.json() or {}).get("hits") or []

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
                hits = (search_resp.json() or {}).get("hits") or []

            if not hits:
                raise RuntimeError(f"'{search_query}' ke liye koi video nahi mili. Koi doosra keyword try karein.")

            random.shuffle(hits)

            video_bytes = None
            thumb_bytes = None
            chosen_source_url = ""
            chosen_title = ""
            chosen_creator = "@pixabay_creator"

            for item in hits:
                source_url = (item.get("pageURL") or "").strip()
                if not source_url or source_url.rstrip("/").lower() in existing_urls:
                    continue

                vids = item.get("videos") or {}
                chosen_vid = None
                for quality in ("medium", "small", "large", "tiny"):
                    cand = vids.get(quality) or {}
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
