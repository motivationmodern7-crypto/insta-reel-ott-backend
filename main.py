import base64
import glob
import json
import mimetypes
import os
import re
import shutil
import subprocess
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import requests
import yt_dlp
from fastapi import FastAPI, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse, Response, StreamingResponse
from pydantic import BaseModel
from supabase import Client, create_client

# ==================== CONFIG & ENV VARS ====================
SUPABASE_URL = (os.getenv("SUPABASE_URL") or "").strip()
SUPABASE_KEY = (
    os.getenv("SUPABASE_SERVICE_ROLE_KEY")
    or os.getenv("SUPABASE_SERVICE_KEY")
    or ""
).strip()
TELEGRAM_BOT_TOKEN = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
TELEGRAM_CHANNEL_ID = (
    os.getenv("TELEGRAM_CHANNEL_ID")
    or os.getenv("TELEGRAM_CHAT_ID")
    or ""
).strip()
THUMBNAIL_BUCKET = (os.getenv("THUMBNAIL_BUCKET") or "thumbnails").strip()

IG_COOKIES_B64 = (os.getenv("IG_COOKIES_B64") or "").strip()
YT_COOKIES_B64 = (os.getenv("YT_COOKIES_B64") or "").strip()
FB_COOKIES_B64 = (os.getenv("FB_COOKIES_B64") or "").strip()
TT_COOKIES_B64 = (os.getenv("TT_COOKIES_B64") or "").strip()

ALLOWED_ORIGINS_ENV = (os.getenv("ALLOWED_ORIGINS") or "*").strip()
ALLOWED_ORIGINS = (
    ["*"]
    if ALLOWED_ORIGINS_ENV == "*"
    else [o.strip() for o in ALLOWED_ORIGINS_ENV.split(",") if o.strip()]
)

TG_UPLOAD_LIMIT_BYTES = 50 * 1024 * 1024  # Standard Bot API multipart upload limit
IMAGE_EXTS = (".jpg", ".jpeg", ".png", ".webp", ".gif", ".heic", ".avif")
VIDEO_EXTS = (".mp4", ".mov", ".mkv", ".webm", ".m4v")

if not SUPABASE_URL or not SUPABASE_KEY:
    raise RuntimeError("Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY env var.")

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

app = FastAPI(title="Reelgram Backend API", version="2.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Range", "Accept-Ranges", "Content-Length", "Content-Type"],
)

# Short-lived in-memory cache for Telegram file URLs so scrub/Range requests stay fast
_tg_file_cache: Dict[str, Tuple[str, float]] = {}
TG_FILE_CACHE_TTL = 1800  # 30 minutes (Telegram links stay valid >= 1 hour)


# ==================== SCHEMAS ====================
class ProcessReelRequest(BaseModel):
    url: str
    user_id: str = "default-user"
    title: Optional[str] = None
    category: str = "General"


class UpdateCategoryRequest(BaseModel):
    category: str
    user_id: Optional[str] = None


# ==================== URL & TEXT HELPERS ====================
def clean_category(raw: Optional[str]) -> str:
    txt = re.sub(r"\s+", " ", (raw or "").strip())
    if not txt:
        return "General"
    return txt[0].upper() + txt[1:]


def clean_username(raw: Optional[str], fallback: str = "@reelgram_creator") -> str:
    txt = (raw or "").strip().lstrip("@")
    if not txt:
        return fallback
    txt = txt.split()[0].strip(".,;:|/")
    return f"@{txt}" if txt else fallback


def clean_caption(raw_title: Optional[str], username: str, fallback: str = "Untitled Reel") -> str:
    title = re.sub(r"\s+", " ", (raw_title or "").strip())
    handle = username.lstrip("@").strip()
    if handle and title.lower().startswith(handle.lower()):
        stripped = re.sub(r"^[\s—–\-:|]+", "", title[len(handle):]).strip()
        if stripped:
            title = stripped
    return (title or fallback)[:180]


def detect_platform(url: str) -> str:
    host = (urlparse(url).netloc or "").lower()
    if "instagram.com" in host or "instagr.am" in host:
        return "instagram"
    if "youtube.com" in host or "youtu.be" in host:
        return "youtube"
    if "tiktok.com" in host:
        return "tiktok"
    if "facebook.com" in host or "fb.watch" in host or "fb.com" in host:
        return "facebook"
    return "other"


def is_photo_fallback_supported(url: str) -> bool:
    u = (url or "").lower()
    if re.search(r"instagram\.com/(?:p|reel|reels)/[a-z0-9_-]+", u):
        return True
    if re.search(r"tiktok\.com/(?:@[^/]+/)?photo/\d+", u):
        return True
    return False


def extract_media_key(raw_url: str) -> str:
    u = (raw_url or "").strip()
    m_ig = re.search(r"instagram\.com/(?:reel|reels|p|tv)/([A-Za-z0-9_-]+)", u, re.I)
    if m_ig:
        return f"ig:{m_ig.group(1).lower()}"

    m_yt = re.search(
        r"(?:youtube\.com/shorts/|youtube\.com/watch\?.*v=|youtu\.be/|youtube\.com/embed/)([A-Za-z0-9_-]{11})",
        u,
        re.I,
    )
    if m_yt:
        return f"yt:{m_yt.group(1)}"

    m_tt = re.search(r"tiktok\.com/(?:@[^/]*/)?(?:video|photo)/(\d+)", u, re.I)
    if m_tt:
        return f"tt:{m_tt.group(1)}"

    parsed = urlparse(u)
    clean_path = parsed.path.rstrip("/").lower()
    return f"{parsed.netloc.lower().replace('www.', '')}{clean_path}"


def normalize_url_comparable(raw_url: str) -> str:
    u = (raw_url or "").strip().lower()
    u = re.sub(r"^https?://(www\.)?", "", u)
    return u.split("?")[0].rstrip("/")


def find_existing_duplicate(url: str, user_id: str) -> Optional[Dict[str, Any]]:
    target_key = extract_media_key(url)
    target_norm = normalize_url_comparable(url)
    try:
        res = (
            supabase.table("user_reels")
            .select("id, source_url, category, user_id")
            .eq("user_id", user_id)
            .execute()
        )
        for row in res.data or []:
            src = row.get("source_url") or ""
            if not src:
                continue
            if (target_key and extract_media_key(src) == target_key) or (
                target_norm and normalize_url_comparable(src) == target_norm
            ):
                return row
    except Exception:
        pass
    return None


def write_platform_cookies(platform: str, tmpdir: str) -> Optional[str]:
    b64_map = {
        "instagram": IG_COOKIES_B64,
        "youtube": YT_COOKIES_B64,
        "facebook": FB_COOKIES_B64,
        "tiktok": TT_COOKIES_B64,
    }
    b64_val = b64_map.get(platform) or ""
    if not b64_val:
        return None
    try:
        decoded = base64.b64decode(b64_val)
        cookie_path = os.path.join(tmpdir, f"{platform}_cookies.txt")
        with open(cookie_path, "wb") as cf:
            cf.write(decoded)
        return cookie_path
    except Exception:
        return None


# ==================== SUPABASE STORAGE & DB HELPERS ====================
def upload_to_supabase_storage(
    file_path: str,
    folder: str = "covers",
    explicit_content_type: Optional[str] = None,
) -> str:
    ext = Path(file_path).suffix.lower() or ".jpg"
    mime_type = explicit_content_type or mimetypes.guess_type(file_path)[0] or "image/jpeg"
    object_path = f"{folder}/{uuid.uuid4().hex}{ext}"

    with open(file_path, "rb") as f:
        data = f.read()

    supabase.storage.from_(THUMBNAIL_BUCKET).upload(
        path=object_path,
        file=data,
        file_options={"content-type": mime_type},
    )
    public_url = supabase.storage.from_(THUMBNAIL_BUCKET).get_public_url(object_path)
    return public_url if isinstance(public_url, str) else str(public_url)


def safe_insert_user_reel(row: Dict[str, Any]) -> Dict[str, Any]:
    """
    Inserts into user_reels. If optional `media_type` column has not been
    added in Supabase yet, retries cleanly without it.
    """
    try:
        res = supabase.table("user_reels").insert(row).execute()
        if res.data:
            return res.data[0]
    except Exception as exc:
        err_txt = str(exc)
        if "media_type" in row and ("media_type" in err_txt or "PGRST204" in err_txt):
            trimmed = {k: v for k, v in row.items() if k != "media_type"}
            res = supabase.table("user_reels").insert(trimmed).execute()
            if res.data:
                return res.data[0]
        raise
    raise RuntimeError("Supabase insert returned no data.")


# ==================== MEDIA THUMBNAIL & TELEGRAM HELPERS ====================
def extract_video_thumbnail_ffmpeg(video_path: str, out_jpg_path: str) -> bool:
    if not shutil.which("ffmpeg"):
        return False
    for ts in ("00:00:01", "00:00:00"):
        cmd = [
            "ffmpeg",
            "-y",
            "-ss",
            ts,
            "-i",
            video_path,
            "-vframes",
            "1",
            "-q:v",
            "3",
            out_jpg_path,
        ]
        try:
            proc = subprocess.run(cmd, capture_output=True, timeout=25)
            if proc.returncode == 0 and os.path.exists(out_jpg_path) and os.path.getsize(out_jpg_path) > 0:
                return True
        except Exception:
            continue
    return False


def download_remote_thumbnail(thumb_url: str, tmpdir: str) -> Optional[str]:
    if not thumb_url or not thumb_url.startswith("http"):
        return None
    try:
        resp = requests.get(thumb_url, timeout=20)
        if not resp.ok or not resp.content:
            return None
        ctype = (resp.headers.get("Content-Type") or "").lower()
        ext = ".webp" if "webp" in ctype else ".png" if "png" in ctype else ".jpg"
        out_path = os.path.join(tmpdir, f"remote_thumb{ext}")
        with open(out_path, "wb") as f:
            f.write(resp.content)
        return out_path
    except Exception:
        return None


def upload_file_to_telegram(
    file_path: str,
    caption: str = "",
    is_image: bool = False,
) -> str:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHANNEL_ID:
        raise RuntimeError("Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHANNEL_ID env var.")

    file_size = os.path.getsize(file_path)
    if file_size > TG_UPLOAD_LIMIT_BYTES:
        mb = round(file_size / (1024 * 1024), 1)
        raise HTTPException(
            status_code=413,
            detail=f"File size ({mb} MB) Telegram Bot API 50 MB upload limit se bada hai.",
        )

    mime_type = mimetypes.guess_type(file_path)[0] or (
        "image/jpeg" if is_image else "video/mp4"
    )
    safe_caption = (caption or "")[:1024]

    if is_image:
        # sendDocument preserves original quality without compression
        endpoint = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendDocument"
        field_name = "document"
        data_payload = {"chat_id": TELEGRAM_CHANNEL_ID, "caption": safe_caption}
    else:
        endpoint = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendVideo"
        field_name = "video"
        data_payload = {
            "chat_id": TELEGRAM_CHANNEL_ID,
            "caption": safe_caption,
            "supports_streaming": "true",
        }

    with open(file_path, "rb") as f:
        resp = requests.post(
            endpoint,
            data=data_payload,
            files={field_name: (os.path.basename(file_path), f, mime_type)},
            timeout=180,
        )

    tg_json = resp.json() if resp.content else {}
    if not resp.ok or not tg_json.get("ok"):
        # Fallback for videos rejected by sendVideo (e.g., unusual codec/container)
        if not is_image:
            with open(file_path, "rb") as f_doc:
                doc_resp = requests.post(
                    f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendDocument",
                    data={"chat_id": TELEGRAM_CHANNEL_ID, "caption": safe_caption},
                    files={"document": (os.path.basename(file_path), f_doc, mime_type)},
                    timeout=180,
                )
            doc_json = doc_resp.json() if doc_resp.content else {}
            if doc_resp.ok and doc_json.get("ok"):
                return doc_json["result"]["document"]["file_id"]
        desc = tg_json.get("description") or f"Telegram upload failed ({resp.status_code})"
        raise RuntimeError(desc)

    result = tg_json["result"]
    if is_image:
        return result["document"]["file_id"]
    if "video" in result:
        return result["video"]["file_id"]
    return result["document"]["file_id"]


def get_telegram_file_url(tg_file_id: str, force_refresh: bool = False) -> Tuple[str, str]:
    now = time.time()
    cached = _tg_file_cache.get(tg_file_id)
    if not force_refresh and cached and cached[1] > now:
        file_url, _ = cached
        return file_url, urlparse(file_url).path

    resp = requests.get(
        f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getFile",
        params={"file_id": tg_file_id},
        timeout=20,
    )
    data = resp.json() if resp.content else {}
    if not resp.ok or not data.get("ok"):
        desc = data.get("description") or f"getFile failed ({resp.status_code})"
        if "too big" in desc.lower():
            raise HTTPException(
                status_code=413,
                detail="File 20 MB se badi hai — standard Telegram Bot API getFile limit exceed ho gayi.",
            )
        raise HTTPException(status_code=502, detail=f"Telegram getFile error: {desc}")

    file_path = data["result"]["file_path"]
    file_url = f"https://api.telegram.org/file/bot{TELEGRAM_BOT_TOKEN}/{file_path}"
    _tg_file_cache[tg_file_id] = (file_url, now + TG_FILE_CACHE_TTL)
    return file_url, file_path


def detect_content_type(file_path: str, row: Dict[str, Any]) -> str:
    guessed = mimetypes.guess_type(file_path or "")[0]
    if guessed:
        return guessed
    media_type = str(row.get("media_type") or "").lower()
    video_url = str(row.get("video_url") or "").lower().split("?")[0]
    if media_type in ("image", "photo") or video_url.endswith(IMAGE_EXTS):
        return "image/jpeg"
    return "video/mp4"


# ==================== DOWNLOADERS (yt-dlp + gallery-dl) ====================
def download_video_with_ytdlp(
    url: str,
    output_dir: str,
    cookies_path: Optional[str] = None,
) -> Tuple[str, Dict[str, Any]]:
    ydl_opts: Dict[str, Any] = {
        "outtmpl": os.path.join(output_dir, "%(id)s.%(ext)s"),
        "format": "best[ext=mp4][vcodec^=avc1]/bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best",
        "merge_output_format": "mp4",
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "retries": 3,
        "socket_timeout": 30,
    }
    if cookies_path and os.path.exists(cookies_path):
        ydl_opts["cookiefile"] = cookies_path

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        if not info:
            raise RuntimeError("Could not extract video info.")
        if "entries" in info and info["entries"]:
            info = next((e for e in info["entries"] if e), info)
        downloaded = ydl.prepare_filename(info)

    if not os.path.exists(downloaded):
        base_mp4 = os.path.splitext(downloaded)[0] + ".mp4"
        if os.path.exists(base_mp4):
            downloaded = base_mp4
        else:
            candidates = sorted(
                f for f in glob.glob(os.path.join(output_dir, "*"))
                if os.path.isfile(f) and f.lower().endswith(VIDEO_EXTS)
            )
            if not candidates:
                raise RuntimeError("There is no video file downloaded for this URL.")
            downloaded = candidates[0]

    return downloaded, info


def download_photos_with_gallery_dl(
    url: str,
    output_dir: str,
    cookies_path: Optional[str] = None,
) -> Tuple[List[str], Dict[str, Any]]:
    cmd = [
        "gallery-dl",
        "-D",
        output_dir,
        "--no-part",
        "--no-input",
        "--write-metadata",
        "--retries",
        "3",
        "--http-timeout",
        "30",
    ]
    if cookies_path and os.path.exists(cookies_path):
        cmd.extend(["--cookies", cookies_path])
    cmd.append(url)

    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "gallery-dl failed").strip()
        raise RuntimeError(f"gallery-dl error: {err[:300]}")

    image_files: List[str] = []
    json_files: List[str] = []
    for root, _, files in os.walk(output_dir):
        for fname in sorted(files):
            full_path = os.path.join(root, fname)
            lower = fname.lower()
            if lower.endswith(IMAGE_EXTS):
                image_files.append(full_path)
            elif lower.endswith(".json"):
                json_files.append(full_path)

    image_files.sort()
    json_files.sort()

    meta: Dict[str, Any] = {}
    if image_files:
        sidecar = f"{image_files[0]}.json"
        meta_path = sidecar if os.path.exists(sidecar) else (json_files[0] if json_files else "")
        if meta_path:
            try:
                with open(meta_path, "r", encoding="utf-8") as jf:
                    meta = json.load(jf)
            except Exception:
                meta = {}

    return image_files, meta


def process_photo_post_via_gallery_dl(
    url: str,
    user_id: str,
    category: str,
    custom_title: Optional[str],
    platform: str,
    cookies_path: Optional[str],
    tmpdir: str,
) -> Dict[str, Any]:
    photos_dir = os.path.join(tmpdir, "photos")
    os.makedirs(photos_dir, exist_ok=True)

    image_files, meta = download_photos_with_gallery_dl(url, photos_dir, cookies_path=cookies_path)
    if not image_files:
        raise HTTPException(status_code=400, detail="Is link mein koi photo nahi mili.")

    raw_user = (
        meta.get("username")
        or (meta.get("author") or {}).get("uniqueId")
        or (meta.get("user") or {}).get("username")
        or platform
    )
    username = clean_username(str(raw_user), fallback=f"@{platform}")

    raw_desc = (meta.get("description") or meta.get("title") or "").strip()
    first_line = raw_desc.splitlines()[0] if raw_desc else ""
    base_title = clean_caption(custom_title or first_line, username, fallback=f"{platform.title()} Photo")

    total = len(image_files)
    saved_items: List[Dict[str, Any]] = []

    for idx, img_path in enumerate(image_files, start=1):
        slide_title = f"{base_title} ({idx}/{total})" if total > 1 else base_title
        tg_caption = f"{username} | {category} | {slide_title}"
        tg_file_id = upload_file_to_telegram(img_path, caption=tg_caption, is_image=True)

        public_img_url = ""
        try:
            public_img_url = upload_to_supabase_storage(img_path, folder="photos")
        except Exception:
            public_img_url = ""

        row = {
            "user_id": user_id,
            "source_url": url,
            "ig_username": username,
            "ai_title": slide_title,
            "category": category,
            "tg_file_id": tg_file_id,
            "thumbnail_url": public_img_url,
            "video_url": public_img_url,
            "media_type": "image",
        }
        saved_items.append(safe_insert_user_reel(row))

    return {
        "status": "ok",
        "media_type": "image",
        "count": len(saved_items),
        "reel": saved_items[0],
        "items": saved_items,
    }


# ==================== ROUTES ====================
@app.get("/")
@app.get("/health")
def health_check():
    return {"status": "ok", "service": "reelgram-backend"}


@app.post("/api/reels/process")
def process_reel(payload: ProcessReelRequest):
    url = (payload.url or "").strip()
    if not url or not re.match(r"^https?://", url, re.I):
        raise HTTPException(status_code=400, detail="Valid http/https URL bhejein.")

    user_id = (payload.user_id or "default-user").strip() or "default-user"
    category = clean_category(payload.category)
    platform = detect_platform(url)

    dup = find_existing_duplicate(url, user_id)
    if dup:
        raise HTTPException(
            status_code=409,
            detail={"message": f"Already saved in {dup.get('category') or 'General'}."},
        )

    with tempfile.TemporaryDirectory() as tmpdir:
        cookies_path = write_platform_cookies(platform, tmpdir)

        try:
            # Direct gallery-dl route for TikTok photo posts
            if platform == "tiktok" and re.search(r"/photo/\d+", url, re.I):
                return process_photo_post_via_gallery_dl(
                    url=url,
                    user_id=user_id,
                    category=category,
                    custom_title=payload.title,
                    platform=platform,
                    cookies_path=cookies_path,
                    tmpdir=tmpdir,
                )

            video_path, info = download_video_with_ytdlp(url, tmpdir, cookies_path=cookies_path)

        except HTTPException:
            raise
        except Exception as ytdlp_err:
            err_txt = str(ytdlp_err).lower()
            should_try_photos = is_photo_fallback_supported(url) and (
                "no video" in err_txt
                or "no formats" in err_txt
                or "unsupported url" in err_txt
                or "/p/" in url.lower()
                or "/photo/" in url.lower()
            )
            if should_try_photos:
                try:
                    return process_photo_post_via_gallery_dl(
                        url=url,
                        user_id=user_id,
                        category=category,
                        custom_title=payload.title,
                        platform=platform,
                        cookies_path=cookies_path,
                        tmpdir=tmpdir,
                    )
                except HTTPException:
                    raise
                except Exception as gdl_err:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Video aur Photo dono download nahi ho sake: {gdl_err}",
                    )
            raise HTTPException(status_code=400, detail=f"Download failed: {str(ytdlp_err)[:300]}")

        raw_user = info.get("uploader_id") or info.get("uploader") or info.get("channel") or platform
        username = clean_username(str(raw_user), fallback=f"@{platform}")
        raw_title = (payload.title or info.get("title") or info.get("description") or "").splitlines()[0]
        final_title = clean_caption(raw_title, username, fallback=f"{platform.title()} Video")

        tg_caption = f"{username} | {category} | {final_title}"
        try:
            tg_file_id = upload_file_to_telegram(video_path, caption=tg_caption, is_image=False)
        except HTTPException:
            raise
        except Exception as tg_err:
            raise HTTPException(status_code=502, detail=f"Telegram upload error: {tg_err}")

        # Generate & store CORS-friendly thumbnail for Bento grid + Face Recognition
        thumb_url = ""
        thumb_jpg = os.path.join(tmpdir, "thumb.jpg")
        local_thumb: Optional[str] = None
        if extract_video_thumbnail_ffmpeg(video_path, thumb_jpg):
            local_thumb = thumb_jpg
        elif info.get("thumbnail"):
            local_thumb = download_remote_thumbnail(str(info["thumbnail"]), tmpdir)

        if local_thumb:
            try:
                thumb_url = upload_to_supabase_storage(local_thumb, folder="covers")
            except Exception:
                thumb_url = str(info.get("thumbnail") or "")
        elif info.get("thumbnail"):
            thumb_url = str(info["thumbnail"])

        row = {
            "user_id": user_id,
            "source_url": url,
            "ig_username": username,
            "ai_title": final_title,
            "category": category,
            "tg_file_id": tg_file_id,
            "thumbnail_url": thumb_url,
            "video_url": "",
            "media_type": "video",
        }
        saved = safe_insert_user_reel(row)
        return {"status": "ok", "media_type": "video", "reel": saved}


@app.post("/api/reels/upload")
async def upload_reel_file(
    file: UploadFile = File(...),
    user_id: str = Form("default-user"),
    category: str = Form("General"),
    title: Optional[str] = Form(None),
    creator: Optional[str] = Form(None),
):
    safe_user_id = (user_id or "default-user").strip() or "default-user"
    safe_category = clean_category(category)
    username = clean_username(creator, fallback="@uploaded")
    ctype = (file.content_type or "").lower()
    ext = Path(file.filename or "").suffix.lower()
    is_image = ctype.startswith("image/") or ext in IMAGE_EXTS

    if not ext:
        ext = ".jpg" if is_image else ".mp4"

    with tempfile.TemporaryDirectory() as tmpdir:
        local_path = os.path.join(tmpdir, f"upload_{uuid.uuid4().hex}{ext}")
        total_bytes = 0
        with open(local_path, "wb") as out:
            while True:
                chunk = await file.read(1024 * 512)
                if not chunk:
                    break
                total_bytes += len(chunk)
                if total_bytes > TG_UPLOAD_LIMIT_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail="File 50 MB Telegram Bot API limit se badi hai.",
                    )
                out.write(chunk)

        if total_bytes == 0:
            raise HTTPException(status_code=400, detail="Empty file received.")

        fallback_title = Path(file.filename or ("Photo" if is_image else "Video")).stem
        final_title = clean_caption(title or fallback_title, username, fallback=fallback_title)
        tg_caption = f"{username} | {safe_category} | {final_title}"

        try:
            tg_file_id = upload_file_to_telegram(local_path, caption=tg_caption, is_image=is_image)
        except HTTPException:
            raise
        except Exception as tg_err:
            raise HTTPException(status_code=502, detail=f"Telegram upload error: {tg_err}")

        thumb_url = ""
        video_url = ""
        if is_image:
            try:
                thumb_url = upload_to_supabase_storage(
                    local_path, folder="photos", explicit_content_type=file.content_type
                )
                video_url = thumb_url
            except Exception:
                thumb_url = ""
        else:
            thumb_jpg = os.path.join(tmpdir, "thumb.jpg")
            if extract_video_thumbnail_ffmpeg(local_path, thumb_jpg):
                try:
                    thumb_url = upload_to_supabase_storage(thumb_jpg, folder="covers")
                except Exception:
                    thumb_url = ""

        row = {
            "user_id": safe_user_id,
            "source_url": "",
            "ig_username": username,
            "ai_title": final_title,
            "category": safe_category,
            "tg_file_id": tg_file_id,
            "thumbnail_url": thumb_url,
            "video_url": video_url,
            "media_type": "image" if is_image else "video",
        }
        saved = safe_insert_user_reel(row)
        return {"status": "ok", "media_type": "image" if is_image else "video", "reel": saved}


@app.api_route("/api/reels/{reel_id}/stream", methods=["GET", "HEAD"])
def stream_reel(reel_id: str, request: Request):
    res = supabase.table("user_reels").select("*").eq("id", reel_id).limit(1).execute()
    if not res.data:
        raise HTTPException(status_code=404, detail="Reel not found.")

    row = res.data[0]
    tg_file_id = (row.get("tg_file_id") or "").strip()
    if not tg_file_id:
        fallback_url = (row.get("video_url") or row.get("thumbnail_url") or "").strip()
        if fallback_url.startswith("http"):
            return RedirectResponse(url=fallback_url)
        raise HTTPException(status_code=404, detail="Media file not found.")

    range_header = request.headers.get("range")
    req_headers = {"Range": range_header} if range_header else {}

    tg_url, tg_path = get_telegram_file_url(tg_file_id, force_refresh=False)
    upstream = requests.get(tg_url, headers=req_headers, stream=True, timeout=60)

    # Refresh expired Telegram file path once automatically
    if upstream.status_code in (401, 403, 404):
        upstream.close()
        tg_url, tg_path = get_telegram_file_url(tg_file_id, force_refresh=True)
        upstream = requests.get(tg_url, headers=req_headers, stream=True, timeout=60)

    if upstream.status_code not in (200, 206):
        status = upstream.status_code
        upstream.close()
        raise HTTPException(status_code=502, detail=f"Telegram stream error ({status})")

    content_type = detect_content_type(tg_path, row)
    resp_headers = {
        "Accept-Ranges": "bytes",
        "Cache-Control": "public, max-age=86400",
    }
    for h in ("Content-Range", "Content-Length"):
        if h in upstream.headers:
            resp_headers[h] = upstream.headers[h]

    if request.method == "HEAD":
        upstream.close()
        return Response(status_code=upstream.status_code, media_type=content_type, headers=resp_headers)

    def iter_bytes():
        try:
            for chunk in upstream.iter_content(chunk_size=1024 * 256):
                if chunk:
                    yield chunk
        finally:
            upstream.close()

    return StreamingResponse(
        iter_bytes(),
        status_code=upstream.status_code,
        media_type=content_type,
        headers=resp_headers,
    )


@app.patch("/api/reels/{reel_id}/category")
def update_reel_category(reel_id: str, payload: UpdateCategoryRequest):
    new_cat = clean_category(payload.category)
    res = (
        supabase.table("user_reels")
        .update({"category": new_cat})
        .eq("id", reel_id)
        .execute()
    )
    if not res.data:
        raise HTTPException(status_code=404, detail="Reel not found.")
    return {"status": "ok", "id": reel_id, "category": new_cat}


@app.delete("/api/reels/{reel_id}")
def delete_reel(reel_id: str, user_id: Optional[str] = Query(default=None)):
    # Note: Strict multi-user lock ke liye `.eq("user_id", user_id)` lagaya ja sakta hai.
    # Abhi flexible rakha hai taaki Extension UUID aur Guest workspace dono delete kar sakein.
    res = supabase.table("user_reels").delete().eq("id", reel_id).execute()
    if not res.data:
        raise HTTPException(status_code=404, detail="Reel not found.")
    return {"status": "ok", "deleted_id": reel_id}
