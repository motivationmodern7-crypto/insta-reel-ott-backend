import asyncio
import base64
import glob
import html as html_lib
import json
import mimetypes
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import uuid
from collections import OrderedDict, deque
from contextlib import asynccontextmanager
from http.cookiejar import MozillaCookieJar
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

import requests
import yt_dlp
from fastapi import FastAPI, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from requests.adapters import HTTPAdapter
from starlette.concurrency import run_in_threadpool
from supabase import Client, create_client

try:
    import cryptg as _cryptg  # noqa: F401
    CRYPTG_ENABLED = True
except Exception:
    CRYPTG_ENABLED = False

try:
    from telethon import TelegramClient
    from telethon.errors import FileReferenceExpiredError
    from telethon.tl.types import DocumentAttributeVideo, PeerChannel
except ImportError:
    TelegramClient = None  # type: ignore
    FileReferenceExpiredError = Exception  # type: ignore
    DocumentAttributeVideo = None  # type: ignore
    PeerChannel = None  # type: ignore


# ==================== CONFIG & ENV VARS ====================
SUPABASE_URL = (os.getenv("SUPABASE_URL") or "").strip()
SUPABASE_KEY = (
    os.getenv("SUPABASE_SERVICE_ROLE_KEY")
    or os.getenv("SUPABASE_SERVICE_KEY")
    or ""
).strip()
TELEGRAM_BOT_TOKEN = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
TELEGRAM_API_ID = int((os.getenv("TELEGRAM_API_ID") or "0").strip() or 0)
TELEGRAM_API_HASH = (os.getenv("TELEGRAM_API_HASH") or "").strip()
TELEGRAM_CHANNEL_ID = (
    os.getenv("TELEGRAM_CHANNEL_ID")
    or os.getenv("TELEGRAM_CHAT_ID")
    or ""
).strip()
TELEGRAM_ADULT_CHANNEL_ID = (
    os.getenv("TELEGRAM_ADULT_CHANNEL_ID")
    or os.getenv("TG_ADULT_CHANNEL_ID")
    or ""
).strip()
BACKEND_PUBLIC_URL = (
    os.getenv("BACKEND_PUBLIC_URL")
    or "https://reelgram.dpdns.org"
).strip().rstrip("/")
THUMBNAIL_BUCKET = (os.getenv("THUMBNAIL_BUCKET") or "thumbnails").strip()

IG_COOKIES_B64 = (os.getenv("IG_COOKIES_B64") or "").strip()
YT_COOKIES_B64 = (os.getenv("YT_COOKIES_B64") or "").strip()
FB_COOKIES_B64 = (os.getenv("FB_COOKIES_B64") or "").strip()
TT_COOKIES_B64 = (os.getenv("TT_COOKIES_B64") or "").strip()
PH_COOKIES_B64 = (os.getenv("PH_COOKIES_B64") or "").strip()
DISKWALA_COOKIES_B64 = (os.getenv("DISKWALA_COOKIES_B64") or "").strip()
DISKWALA_API_URL = (os.getenv("DISKWALA_API_URL") or "").strip()
DISKWALA_API_KEY = (os.getenv("DISKWALA_API_KEY") or "").strip()

ALLOWED_ORIGINS_ENV = (os.getenv("ALLOWED_ORIGINS") or "*").strip()
ALLOWED_ORIGINS = (
    ["*"]
    if ALLOWED_ORIGINS_ENV == "*"
    else [o.strip() for o in ALLOWED_ORIGINS_ENV.split(",") if o.strip()]
)

MTPROTO_ENABLED = bool(
    TelegramClient and TELEGRAM_API_ID and TELEGRAM_API_HASH and TELEGRAM_BOT_TOKEN
)
TG_BOT_API_LIMIT_BYTES = 50 * 1024 * 1024        # Standard HTTP Bot API cap (50 MB)
TG_MTPROTO_LIMIT_BYTES = 2000 * 1024 * 1024      # Telegram MTProto bot cap (2000 MB / ~2 GB)
TG_UPLOAD_LIMIT_BYTES = TG_MTPROTO_LIMIT_BYTES if MTPROTO_ENABLED else TG_BOT_API_LIMIT_BYTES
TG_GETFILE_LIMIT_BYTES = 20 * 1024 * 1024        # Legacy HTTP Bot API getFile cap (20 MB)
ADULT_CATEGORY = "Adult"
ADULT_FULL_CATEGORY = "18+ Adult Full"

# Streaming speed & cache tuning
MTPROTO_BLOCK_SIZE = 512 * 1024                  # 512 KB aligned MTProto block
MTPROTO_WORKERS = max(1, min(6, int(os.getenv("MTPROTO_WORKERS") or "4")))
MTPROTO_PREFETCH_BLOCKS = 12                     # 6 MB read-ahead sliding window
BLOCK_CACHE_MAX_BLOCKS = 64                      # 32 MB shared RAM block cache
STREAM_CACHE_DIR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), ".stream_cache"
)
STREAM_CACHE_MAX_BYTES = int(os.getenv("STREAM_CACHE_MAX_MB") or "400") * 1024 * 1024
STREAM_CACHE_FILE_MAX_BYTES = int(os.getenv("STREAM_CACHE_FILE_MAX_MB") or "120") * 1024 * 1024

IMAGE_EXTS = (".jpg", ".jpeg", ".png", ".webp", ".gif", ".heic", ".avif")
VIDEO_EXTS = (".mp4", ".mov", ".mkv", ".webm", ".m4v")
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

if not SUPABASE_URL or not SUPABASE_KEY:
    raise RuntimeError("Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY env var.")

os.makedirs(STREAM_CACHE_DIR, exist_ok=True)
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# ==================== MTPROTO (TELETHON) RUNTIME ====================
_main_loop: Optional[asyncio.AbstractEventLoop] = None
_tg_client: Optional[Any] = None
_tg_client_lock: Optional[asyncio.Lock] = None
_tg_entity_cache: Dict[str, Any] = {}
_mtproto_media_cache: Dict[str, Tuple[Any, int, str, float]] = {}
MTPROTO_MEDIA_CACHE_TTL = 1500  # 25 minutes (refresh before file reference expires)
TELETHON_SESSION_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "reelgram_bot"
)

# Shared RAM block cache + in-flight deduplication (eliminates iPhone/Safari multi-Range stalls)
_block_cache: "OrderedDict[Tuple[str, int], bytes]" = OrderedDict()
_block_inflight: Dict[Tuple[str, int], asyncio.Future] = {}
_mtproto_fetch_sem: Optional[asyncio.Semaphore] = None

# Legacy Bot API small RAM head cache (helps old videos start fast on iPhone)
_legacy_head_cache: "OrderedDict[str, Tuple[bytes, int, str, float]]" = OrderedDict()
LEGACY_HEAD_BYTES = 512 * 1024
LEGACY_HEAD_MAX = 24


def _log(msg: str) -> None:
    print(f"[Reelgram] {msg}", flush=True)


def _disk_cache_path(cache_key: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", cache_key)
    return os.path.join(STREAM_CACHE_DIR, f"{safe}.bin")


def _prune_disk_cache() -> None:
    try:
        entries = []
        total = 0
        for name in os.listdir(STREAM_CACHE_DIR):
            fpath = os.path.join(STREAM_CACHE_DIR, name)
            if not os.path.isfile(fpath) or name.endswith(".part"):
                continue
            try:
                st = os.stat(fpath)
                entries.append((st.st_mtime, st.st_size, fpath))
                total += st.st_size
            except OSError:
                continue
        if total <= STREAM_CACHE_MAX_BYTES:
            return
        entries.sort(key=lambda x: x[0])  # oldest first (LRU)
        for _, sz, fpath in entries:
            if total <= int(STREAM_CACHE_MAX_BYTES * 0.85):
                break
            try:
                os.remove(fpath)
                total -= sz
            except OSError:
                pass
    except Exception:
        pass


def _save_file_to_disk_cache(cache_key: str, src_path: str) -> None:
    try:
        if not os.path.exists(src_path):
            return
        sz = os.path.getsize(src_path)
        if sz <= 0 or sz > STREAM_CACHE_FILE_MAX_BYTES:
            return
        dst = _disk_cache_path(cache_key)
        tmp = f"{dst}.{uuid.uuid4().hex}.part"
        shutil.copyfile(src_path, tmp)
        os.replace(tmp, dst)
        _prune_disk_cache()
    except Exception:
        pass


def _get_valid_disk_cache(cache_key: str, expected_size: int) -> Optional[str]:
    fpath = _disk_cache_path(cache_key)
    try:
        if os.path.isfile(fpath) and os.path.getsize(fpath) == expected_size:
            os.utime(fpath, None)
            return fpath
    except OSError:
        pass
    return None


def _remove_disk_cache_for_file_id(tg_file_id: str) -> None:
    parsed = parse_mtproto_file_id(tg_file_id)
    if not parsed:
        return
    cache_key = f"{parsed[0]}:{parsed[1]}"
    fpath = _disk_cache_path(cache_key)
    try:
        if os.path.exists(fpath):
            os.remove(fpath)
    except OSError:
        pass


async def get_telethon_client():
    global _tg_client, _tg_client_lock
    if not MTPROTO_ENABLED:
        raise RuntimeError("Telethon MTProto not configured (check TELEGRAM_API_ID/HASH/BOT_TOKEN).")
    if _tg_client_lock is None:
        _tg_client_lock = asyncio.Lock()
    async with _tg_client_lock:
        if _tg_client is None:
            _tg_client = TelegramClient(
                TELETHON_SESSION_PATH,
                TELEGRAM_API_ID,
                TELEGRAM_API_HASH,
                connection_retries=5,
                retry_delay=2,
                auto_reconnect=True,
            )
        if not _tg_client.is_connected():
            await _tg_client.connect()
        if not await _tg_client.is_user_authorized():
            await _tg_client.start(bot_token=TELEGRAM_BOT_TOKEN)
        return _tg_client


async def resolve_telethon_entity(client: Any, channel_id: str) -> Any:
    ch = str(channel_id or "").strip()
    if not ch:
        raise RuntimeError("Missing Telegram channel ID.")
    cached = _tg_entity_cache.get(ch)
    if cached is not None:
        return cached

    entity = None
    if re.fullmatch(r"-?\d+", ch):
        num_id = int(ch)
        try:
            entity = await client.get_input_entity(num_id)
        except Exception:
            try:
                entity = await client.get_entity(num_id)
            except Exception:
                if ch.startswith("-100") and PeerChannel is not None:
                    entity = await client.get_entity(PeerChannel(int(ch[4:])))
                else:
                    raise
    else:
        entity = await client.get_entity(ch)

    _tg_entity_cache[ch] = entity
    return entity


def _run_on_main_loop(coro):
    if _main_loop is None or _main_loop.is_closed():
        raise RuntimeError("Server event loop is not running.")
    fut = asyncio.run_coroutine_threadsafe(coro, _main_loop)
    return fut.result()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _main_loop, _tg_client_lock, _mtproto_fetch_sem
    _main_loop = asyncio.get_running_loop()
    _tg_client_lock = asyncio.Lock()
    _mtproto_fetch_sem = asyncio.Semaphore(MTPROTO_WORKERS)
    _log(
        f"Starting v3.4.0-universal-embed | mtproto={MTPROTO_ENABLED} | "
        f"cryptg={CRYPTG_ENABLED} | workers={MTPROTO_WORKERS}"
    )
    if MTPROTO_ENABLED:
        try:
            await get_telethon_client()
        except Exception as exc:
            _log(f"MTProto startup warning (will retry on request): {exc}")
    yield
    if _tg_client is not None:
        try:
            await _tg_client.disconnect()
        except Exception:
            pass


app = FastAPI(title="Reelgram Backend API", version="3.4.0-universal-embed", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Range", "Accept-Ranges", "Content-Length", "Content-Type", "ETag"],
)

# Thread-local keep-alive HTTP sessions (for legacy Bot API files)
_tg_local = threading.local()
_cache_lock = threading.Lock()

_tg_file_cache: Dict[str, Tuple[str, float]] = {}
TG_FILE_CACHE_TTL = 1800  # 30 minutes

_reel_row_cache: Dict[str, Tuple[Dict[str, Any], float]] = {}
REEL_ROW_CACHE_TTL = 300  # 5 minutes
REEL_ROW_CACHE_MAX = 500


def get_tg_session() -> requests.Session:
    session = getattr(_tg_local, "session", None)
    if session is None:
        session = requests.Session()
        adapter = HTTPAdapter(pool_connections=8, pool_maxsize=16, max_retries=1)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        _tg_local.session = session
    return session


def get_reel_row_cached(reel_id: str) -> Optional[Dict[str, Any]]:
    now = time.time()
    key = str(reel_id)
    with _cache_lock:
        cached = _reel_row_cache.get(key)
        if cached and cached[1] > now:
            return cached[0]

    res = (
        supabase.table("user_reels")
        .select("id, tg_file_id, video_url, thumbnail_url, media_type, category, source_url")
        .eq("id", reel_id)
        .limit(1)
        .execute()
    )
    if not res.data:
        return None

    row = res.data[0]
    with _cache_lock:
        if len(_reel_row_cache) >= REEL_ROW_CACHE_MAX:
            _reel_row_cache.clear()
        _reel_row_cache[key] = (row, now + REEL_ROW_CACHE_TTL)
    return row


def fetch_reel_tg_message_link(reel_id: str) -> str:
    try:
        res = (
            supabase.table("user_reels")
            .select("tg_message_link")
            .eq("id", reel_id)
            .limit(1)
            .execute()
        )
        if res.data:
            return str(res.data[0].get("tg_message_link") or "").strip()
    except Exception:
        pass
    return ""


def invalidate_reel_cache(reel_id: str) -> None:
    with _cache_lock:
        _reel_row_cache.pop(str(reel_id), None)


# ==================== SCHEMAS ====================
class ProcessReelRequest(BaseModel):
    url: str
    user_id: str = "default-user"
    title: Optional[str] = None
    category: str = "General"


class UpdateCategoryRequest(BaseModel):
    category: str
    user_id: Optional[str] = None


# ==================== URL, USERNAME & TEXT HELPERS ====================
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def strip_ansi(text: Any) -> str:
    return _ANSI_RE.sub("", str(text or "")).strip()


def is_adult_full_category(raw: Optional[str]) -> bool:
    txt = re.sub(r"\s+", " ", (raw or "").strip().lower())
    return txt in ("18+ adult full", "adult full", "18+ full")


def is_adult_category(raw: Optional[str]) -> bool:
    txt = (raw or "").strip().lower()
    return is_adult_full_category(txt) or bool(re.match(r"^(adult|18\+|nsfw)\b", txt, re.I))


def clean_category(raw: Optional[str]) -> str:
    txt = re.sub(r"\s+", " ", (raw or "").strip())
    if not txt:
        return "General"
    if is_adult_full_category(txt):
        return ADULT_FULL_CATEGORY
    if is_adult_category(txt):
        return ADULT_CATEGORY
    return txt[0].upper() + txt[1:]


def is_numeric_handle(val: Optional[str]) -> bool:
    txt = str(val or "").strip().lstrip("@")
    return bool(re.fullmatch(r"\d+", txt))


def clean_username(raw: Optional[str], fallback: str = "@reelgram_creator") -> str:
    txt = re.sub(r"\s+", " ", (raw or "").strip().lstrip("@")).strip(".,;:|/")
    if not txt:
        return fallback
    return f"@{txt}"


def extract_pornhub_key(raw_url: str) -> str:
    m = re.search(
        r"pornhub(?:premium)?\.(?:com|org|net)/(?:shorties/|embed/|(?:view_video\.php|video/show)\?(?:.*&)?viewkey=)([A-Za-z0-9]+)",
        raw_url or "",
        re.I,
    )
    return m.group(1) if m else ""


def extract_diskwala_id(raw_url: str) -> str:
    m = re.search(
        r"diskwala\.com/(?:app|file|video|v|share|watch)/([A-Za-z0-9_-]{8,64})",
        raw_url or "",
        re.I,
    )
    if m:
        return m.group(1)
    m_q = re.search(r"diskwala\.com/[^?]*\?(?:.*&)?(?:id|file_id|fileId)=([A-Za-z0-9_-]{8,64})", raw_url or "", re.I)
    return m_q.group(1) if m_q else ""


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
    if "pornhub." in host or "pornhubpremium." in host:
        return "pornhub"
    if "diskwala." in host:
        return "diskwala"
    return "other"


def resolve_telegram_channel_id(category: str, platform: str = "", source_url: str = "") -> str:
    is_adult = (
        is_adult_category(category)
        or platform == "pornhub"
        or detect_platform(source_url) == "pornhub"
    )
    if is_adult and TELEGRAM_ADULT_CHANNEL_ID:
        return TELEGRAM_ADULT_CHANNEL_ID
    return TELEGRAM_CHANNEL_ID


def build_tg_channel_link(channel_id: str, message_id: Optional[int] = None) -> str:
    ch = (channel_id or "").strip()
    if ch.startswith("-100"):
        internal_id = ch[4:]
        if message_id:
            return f"https://t.me/c/{internal_id}/{message_id}"
        return f"https://t.me/c/{internal_id}"
    if ch.startswith("@"):
        if message_id:
            return f"https://t.me/{ch.lstrip('@')}/{message_id}"
        return f"https://t.me/{ch.lstrip('@')}"
    return ""


def parse_mtproto_file_id(tg_file_id: str) -> Optional[Tuple[str, int]]:
    raw = (tg_file_id or "").strip()
    if not raw.startswith("mtproto:"):
        return None
    parts = raw.split(":", 2)
    if len(parts) != 3:
        return None
    ch_id = parts[1].strip()
    try:
        msg_id = int(parts[2].strip())
    except ValueError:
        return None
    if not ch_id or msg_id <= 0:
        return None
    return ch_id, msg_id


def parse_tg_message_link(link: str) -> Optional[Tuple[str, int]]:
    raw = (link or "").strip()
    m_priv = re.search(r"t\.me/c/(\d+)/(\d+)", raw)
    if m_priv:
        return f"-100{m_priv.group(1)}", int(m_priv.group(2))
    m_pub = re.search(r"t\.me/([A-Za-z0-9_]+)/(\d+)", raw)
    if m_pub and m_pub.group(1).lower() != "c":
        return f"@{m_pub.group(1)}", int(m_pub.group(2))
    return None


def build_stream_link(reel_id: Any) -> str:
    return f"{BACKEND_PUBLIC_URL}/api/reels/{reel_id}/stream"


def format_telegram_caption(base_caption: str, source_url: str = "") -> str:
    parts = [(base_caption or "").strip()]
    src = (source_url or "").strip()
    if src:
        parts.append(f"Original: {src}")
    return "\n".join(p for p in parts if p)[:1024]


def attach_telegram_links(
    reel_row: Dict[str, Any],
    channel_id: str,
    message_id: Optional[int] = None,
) -> Dict[str, Any]:
    out = dict(reel_row)
    reel_id = out.get("id")
    if reel_id is not None:
        out["telegram_stream_url"] = f"/api/reels/{reel_id}/stream"
        out["stream_url"] = build_stream_link(reel_id)

    tg_file_id = (out.get("tg_file_id") or "").strip()
    if tg_file_id.startswith("mtproto:"):
        out["telegram_file_url"] = ""
    elif tg_file_id and TELEGRAM_BOT_TOKEN:
        try:
            file_url, _ = get_telegram_file_url(tg_file_id, force_refresh=False)
            out["telegram_file_url"] = file_url
        except Exception:
            out["telegram_file_url"] = ""
    else:
        out["telegram_file_url"] = ""

    tg_link = build_tg_channel_link(channel_id, message_id=message_id)
    if tg_link:
        out["tg_message_link"] = tg_link
    return out


def pick_best_username(info: Dict[str, Any], url: str, platform: str) -> str:
    candidates: List[Optional[str]] = []

    if platform == "tiktok" and url:
        m = re.search(r"tiktok\.com/@([^/?#]+)", url, re.I)
        if m:
            candidates.append(m.group(1))

    if platform == "instagram":
        candidates.extend([
            info.get("channel"),
            info.get("uploader"),
            info.get("creator"),
            info.get("uploader_id"),
        ])
    elif platform == "tiktok":
        candidates.extend([
            info.get("uploader"),
            info.get("creator"),
            info.get("channel"),
            info.get("uploader_id"),
        ])
    elif platform == "youtube":
        candidates.extend([
            info.get("uploader_id"),
            info.get("uploader"),
            info.get("channel"),
        ])
    elif platform == "pornhub":
        candidates.extend([
            info.get("uploader"),
            info.get("channel"),
            info.get("creator"),
            info.get("uploader_id"),
        ])
    else:
        candidates.extend([
            info.get("channel"),
            info.get("uploader"),
            info.get("creator"),
            info.get("uploader_id"),
        ])

    for cand in candidates:
        txt = str(cand or "").strip().lstrip("@")
        if not txt or txt.lower() in ("none", "null", "unknown", "na"):
            continue
        if is_numeric_handle(txt):
            continue
        return clean_username(txt, fallback=f"@{platform}")

    return f"@{platform}"


def clean_caption(raw_title: Optional[str], username: str, fallback: str = "Untitled Reel") -> str:
    title = re.sub(r"\s+", " ", (raw_title or "").strip())
    handle = username.lstrip("@").strip()
    if handle and title.lower().startswith(handle.lower()):
        stripped = re.sub(r"^[\s—–\-:|]+", "", title[len(handle):]).strip()
        if stripped:
            title = stripped
    return (title or fallback)[:180]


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

    ph_key = extract_pornhub_key(u)
    if ph_key:
        return f"ph:{ph_key.lower()}"

    dw_id = extract_diskwala_id(u)
    if dw_id:
        return f"dw:{dw_id.lower()}"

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
        "pornhub": PH_COOKIES_B64,
        "diskwala": DISKWALA_COOKIES_B64,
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
    optional_cols = ("media_type", "tg_message_link")
    candidate = dict(row)
    for _ in range(len(optional_cols) + 1):
        try:
            res = supabase.table("user_reels").insert(candidate).execute()
            if res.data:
                return res.data[0]
            raise RuntimeError("Supabase insert returned no data.")
        except Exception as exc:
            err_txt = str(exc)
            removed = False
            for col in optional_cols:
                if col in candidate and (col in err_txt or "PGRST204" in err_txt):
                    candidate.pop(col, None)
                    removed = True
                    break
            if not removed:
                raise
    raise RuntimeError("Supabase insert returned no data.")


# ==================== HIGH-QUALITY FASTSTART & STREAM OPTIMIZER ====================
def probe_video_info(video_path: str) -> Dict[str, Any]:
    info: Dict[str, Any] = {
        "codec": "",
        "pix_fmt": "",
        "width": 0,
        "height": 0,
        "duration": 0.0,
        "audio_codec": "",
        "audio_kbps": 0,
    }
    if not shutil.which("ffprobe"):
        return info
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "stream=codec_type,codec_name,pix_fmt,width,height,bit_rate:format=duration",
        "-of",
        "json",
        video_path,
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        if proc.returncode != 0 or not proc.stdout:
            return info
        data = json.loads(proc.stdout)
        for s in data.get("streams") or []:
            ctype = str(s.get("codec_type") or "").lower()
            if ctype == "video" and not info["codec"]:
                info["codec"] = str(s.get("codec_name") or "").lower()
                info["pix_fmt"] = str(s.get("pix_fmt") or "").lower()
                info["width"] = int(s.get("width") or 0)
                info["height"] = int(s.get("height") or 0)
            elif ctype == "audio" and not info["audio_codec"]:
                info["audio_codec"] = str(s.get("codec_name") or "").lower()
                br = int(s.get("bit_rate") or 0)
                if br > 0:
                    info["audio_kbps"] = br // 1000
        fmt = data.get("format") or {}
        if fmt.get("duration") is not None:
            info["duration"] = float(fmt.get("duration") or 0.0)
    except Exception:
        pass
    return info


def _build_scale_args(width: int, height: int) -> List[str]:
    return ["-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2"]


def optimize_video_for_fast_stream(video_path: str, tmpdir: str) -> str:
    file_size = os.path.getsize(video_path)
    if not shutil.which("ffmpeg"):
        if file_size > TG_UPLOAD_LIMIT_BYTES:
            mb = round(file_size / (1024 * 1024), 1)
            lim_mb = TG_UPLOAD_LIMIT_BYTES // (1024 * 1024)
            raise HTTPException(
                status_code=413,
                detail=f"Video ({mb} MB) Telegram upload limit ({lim_mb} MB) se badi hai aur ffmpeg missing hai.",
            )
        return video_path

    meta = probe_video_info(video_path)
    codec = meta["codec"]
    pix_fmt = meta["pix_fmt"]
    width = meta["width"]
    height = meta["height"]
    audio_codec = meta["audio_codec"]

    codec_ok = codec in ("h264", "") and pix_fmt in ("yuv420p", "")

    if codec_ok:
        remux_path = os.path.join(tmpdir, f"fast_{uuid.uuid4().hex}.mp4")
        cmd = [
            "ffmpeg",
            "-y",
            "-i",
            video_path,
            "-c",
            "copy",
            "-movflags",
            "+faststart",
            remux_path,
        ]
        try:
            proc = subprocess.run(cmd, capture_output=True, timeout=300)
            if proc.returncode == 0 and os.path.exists(remux_path) and os.path.getsize(remux_path) > 0:
                return remux_path
        except Exception:
            pass
        return video_path

    audio_args = (
        ["-c:a", "copy"]
        if audio_codec == "aac"
        else ["-c:a", "aac", "-b:a", "192k"]
    )
    crf_path = os.path.join(tmpdir, f"hq_{uuid.uuid4().hex}.mp4")
    cmd = [
        "ffmpeg",
        "-y",
        "-i",
        video_path,
        *_build_scale_args(width, height),
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-crf",
        "20",
        "-threads",
        "4",
        "-pix_fmt",
        "yuv420p",
        *audio_args,
        "-movflags",
        "+faststart",
        crf_path,
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, timeout=900)
        if proc.returncode == 0 and os.path.exists(crf_path) and os.path.getsize(crf_path) > 0:
            return crf_path
    except Exception:
        pass

    return video_path


# ==================== THUMBNAIL & TELEGRAM HELPERS ====================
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
            "2",
            out_jpg_path,
        ]
        try:
            proc = subprocess.run(cmd, capture_output=True, timeout=25)
            if proc.returncode == 0 and os.path.exists(out_jpg_path) and os.path.getsize(out_jpg_path) > 0:
                return True
        except Exception:
            continue
    return False


def download_remote_thumbnail(
    thumb_url: str,
    tmpdir: str,
    headers: Optional[Dict[str, str]] = None,
) -> Optional[str]:
    if not thumb_url or not thumb_url.startswith("http"):
        return None
    try:
        resp = requests.get(thumb_url, headers=headers or {}, timeout=20)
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


async def _upload_file_mtproto(
    file_path: str,
    caption: str,
    is_image: bool,
    target_channel: str,
    thumb_path: Optional[str] = None,
    video_meta: Optional[Dict[str, Any]] = None,
    progress_cb: Optional[Any] = None,
) -> Tuple[str, int]:
    client = await get_telethon_client()
    entity = await resolve_telethon_entity(client, target_channel)
    safe_caption = (caption or "")[:1024]

    attributes = None
    if not is_image and DocumentAttributeVideo is not None:
        meta = video_meta or {}
        dur = int(round(float(meta.get("duration") or 0)))
        w = int(meta.get("width") or 0)
        h = int(meta.get("height") or 0)
        if w > 0 and h > 0:
            attributes = [
                DocumentAttributeVideo(
                    duration=dur,
                    w=w,
                    h=h,
                    supports_streaming=True,
                )
            ]

    send_kwargs: Dict[str, Any] = {
        "file": file_path,
        "caption": safe_caption,
        "force_document": is_image,
        "supports_streaming": (not is_image),
        "attributes": attributes,
        "thumb": thumb_path if (thumb_path and os.path.exists(thumb_path)) else None,
        "part_size_kb": 512,
    }
    if progress_cb is not None:
        send_kwargs["progress_callback"] = progress_cb
    msg = await client.send_file(entity, **send_kwargs)
    tg_file_id = f"mtproto:{target_channel}:{msg.id}"
    # Warm local disk cache off the main asyncio loop so active streams stay smooth
    if not is_image:
        await asyncio.to_thread(_save_file_to_disk_cache, f"{target_channel}:{msg.id}", file_path)
    return tg_file_id, msg.id


def upload_file_to_telegram(
    file_path: str,
    caption: str = "",
    is_image: bool = False,
    channel_id: Optional[str] = None,
    thumb_path: Optional[str] = None,
    progress_cb: Optional[Any] = None,
) -> Tuple[str, Optional[int]]:
    target_channel = (channel_id or TELEGRAM_CHANNEL_ID or "").strip()
    if not TELEGRAM_BOT_TOKEN or not target_channel:
        raise RuntimeError("Missing TELEGRAM_BOT_TOKEN or target Telegram channel ID.")

    file_size = os.path.getsize(file_path)
    if file_size > TG_UPLOAD_LIMIT_BYTES:
        mb = round(file_size / (1024 * 1024), 1)
        lim_mb = TG_UPLOAD_LIMIT_BYTES // (1024 * 1024)
        raise HTTPException(
            status_code=413,
            detail=f"File size ({mb} MB) Telegram {lim_mb} MB upload limit se bada hai.",
        )

    if MTPROTO_ENABLED:
        _log(f"Uploading {round(file_size / (1024 * 1024), 2)} MB via MTProto...")
        vmeta = None if is_image else probe_video_info(file_path)
        return _run_on_main_loop(
            _upload_file_mtproto(
                file_path=file_path,
                caption=caption,
                is_image=is_image,
                target_channel=target_channel,
                thumb_path=thumb_path,
                video_meta=vmeta,
                progress_cb=progress_cb,
            )
        )

    # Legacy HTTP Bot API fallback (used only if API_ID / API_HASH not set)
    mime_type = mimetypes.guess_type(file_path)[0] or (
        "image/jpeg" if is_image else "video/mp4"
    )
    safe_caption = (caption or "")[:1024]
    tg_session = get_tg_session()

    if is_image:
        endpoint = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendDocument"
        field_name = "document"
        data_payload = {"chat_id": target_channel, "caption": safe_caption}
    else:
        endpoint = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendVideo"
        field_name = "video"
        data_payload = {
            "chat_id": target_channel,
            "caption": safe_caption,
            "supports_streaming": "true",
        }

    with open(file_path, "rb") as f:
        resp = tg_session.post(
            endpoint,
            data=data_payload,
            files={field_name: (os.path.basename(file_path), f, mime_type)},
            timeout=180,
        )

    tg_json = resp.json() if resp.content else {}
    if not resp.ok or not tg_json.get("ok"):
        if not is_image:
            with open(file_path, "rb") as f_doc:
                doc_resp = tg_session.post(
                    f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendDocument",
                    data={"chat_id": target_channel, "caption": safe_caption},
                    files={"document": (os.path.basename(file_path), f_doc, mime_type)},
                    timeout=180,
                )
            doc_json = doc_resp.json() if doc_resp.content else {}
            if doc_resp.ok and doc_json.get("ok"):
                res_doc = doc_json["result"]
                return res_doc["document"]["file_id"], res_doc.get("message_id")
        desc = tg_json.get("description") or f"Telegram upload failed ({resp.status_code})"
        raise RuntimeError(desc)

    result = tg_json["result"]
    msg_id = result.get("message_id")
    if is_image:
        return result["document"]["file_id"], msg_id
    if "video" in result:
        return result["video"]["file_id"], msg_id
    return result["document"]["file_id"], msg_id


def get_telegram_file_url(tg_file_id: str, force_refresh: bool = False) -> Tuple[str, str]:
    now = time.time()
    if not force_refresh:
        with _cache_lock:
            cached = _tg_file_cache.get(tg_file_id)
            if cached and cached[1] > now:
                file_url, _ = cached
                return file_url, urlparse(file_url).path

    resp = get_tg_session().get(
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
    with _cache_lock:
        if len(_tg_file_cache) >= REEL_ROW_CACHE_MAX:
            _tg_file_cache.clear()
        _tg_file_cache[tg_file_id] = (file_url, now + TG_FILE_CACHE_TTL)
    return file_url, file_path


def detect_content_type(file_path: str, row: Dict[str, Any]) -> str:
    guessed = (mimetypes.guess_type(file_path or "")[0] or "").lower()
    if guessed.startswith("video/") or guessed.startswith("image/"):
        return guessed
    media_type = str(row.get("media_type") or "").lower()
    video_url = str(row.get("video_url") or "").lower().split("?")[0]
    if media_type in ("image", "photo") or video_url.endswith(IMAGE_EXTS):
        return "image/jpeg"
    return "video/mp4"


# ==================== PARALLEL MTPROTO + DISK/RAM CACHE STREAMING ====================
def _parse_range_header(range_header: str, total_size: int) -> Optional[Tuple[int, int]]:
    m = re.match(r"bytes=(\d*)-(\d*)", (range_header or "").strip(), re.I)
    if not m:
        return None
    start_s, end_s = m.group(1), m.group(2)
    if not start_s and not end_s:
        return None
    if start_s:
        start = int(start_s)
        end = int(end_s) if end_s else total_size - 1
    else:
        suffix = int(end_s)
        if suffix <= 0:
            return None
        start = max(0, total_size - suffix)
        end = total_size - 1
    if start >= total_size:
        return None
    end = min(end, total_size - 1)
    if start > end:
        return None
    return start, end


async def get_mtproto_media_info(
    channel_id: str,
    msg_id: int,
    row: Dict[str, Any],
    force_refresh: bool = False,
) -> Tuple[Any, int, str]:
    cache_key = f"{channel_id}:{msg_id}"
    now = time.time()
    if not force_refresh:
        cached = _mtproto_media_cache.get(cache_key)
        if cached and cached[3] > now:
            return cached[0], cached[1], cached[2]

    client = await get_telethon_client()
    entity = await resolve_telethon_entity(client, channel_id)
    msg = await client.get_messages(entity, ids=msg_id)
    if not msg or not msg.media or not msg.file:
        raise HTTPException(status_code=404, detail="Telegram channel mein yeh media nahi mili.")

    file_size = int(msg.file.size or 0)
    if file_size <= 0:
        raise HTTPException(status_code=502, detail="Telegram file size read nahi ho saka.")

    mime = (msg.file.mime_type or "").lower()
    if mime.startswith("video/") or mime.startswith("image/"):
        content_type = mime
    else:
        content_type = detect_content_type(msg.file.name or "", row)

    if len(_mtproto_media_cache) >= REEL_ROW_CACHE_MAX:
        _mtproto_media_cache.clear()
    _mtproto_media_cache[cache_key] = (
        msg.media,
        file_size,
        content_type,
        now + MTPROTO_MEDIA_CACHE_TTL,
    )
    return msg.media, file_size, content_type


def _put_block_cache(bkey: Tuple[str, int], data: bytes) -> None:
    if not data:
        return
    _block_cache[bkey] = data
    _block_cache.move_to_end(bkey)
    while len(_block_cache) > BLOCK_CACHE_MAX_BLOCKS:
        _block_cache.popitem(last=False)


async def _fetch_mtproto_block(
    channel_id: str,
    msg_id: int,
    row: Dict[str, Any],
    media: Any,
    total_size: int,
    block_offset: int,
) -> bytes:
    cache_key = f"{channel_id}:{msg_id}"
    bkey = (cache_key, block_offset)

    cached = _block_cache.get(bkey)
    if cached is not None:
        _block_cache.move_to_end(bkey)
        return cached

    inflight = _block_inflight.get(bkey)
    if inflight is not None:
        return await asyncio.shield(inflight)

    loop = asyncio.get_running_loop()
    fut: asyncio.Future = loop.create_future()
    _block_inflight[bkey] = fut

    async def _do_fetch() -> None:
        nonlocal media
        sem = _mtproto_fetch_sem or asyncio.Semaphore(MTPROTO_WORKERS)
        expected = min(MTPROTO_BLOCK_SIZE, max(0, total_size - block_offset))
        if expected <= 0:
            if not fut.done():
                fut.set_result(b"")
            return
        try:
            async with sem:
                client = await get_telethon_client()
                for attempt in range(2):
                    buf = bytearray()
                    try:
                        async for chunk in client.iter_download(
                            media,
                            offset=block_offset,
                            request_size=MTPROTO_BLOCK_SIZE,
                        ):
                            if not chunk:
                                break
                            if not buf and len(chunk) >= expected:
                                result = chunk[:expected]
                                _put_block_cache(bkey, result)
                                if not fut.done():
                                    fut.set_result(result)
                                return
                            buf.extend(chunk)
                            if len(buf) >= expected:
                                break
                        result = bytes(buf[:expected])
                        _put_block_cache(bkey, result)
                        if not fut.done():
                            fut.set_result(result)
                        return
                    except FileReferenceExpiredError:
                        if attempt == 0:
                            media, _, _ = await get_mtproto_media_info(
                                channel_id, msg_id, row, force_refresh=True
                            )
                            continue
                        raise
        except Exception as exc:
            if not fut.done():
                fut.set_exception(exc)
        finally:
            _block_inflight.pop(bkey, None)

    asyncio.create_task(_do_fetch())
    return await asyncio.shield(fut)


def _stream_local_file_range(
    fpath: str,
    start: int,
    end: int,
    status_code: int,
    content_type: str,
    resp_headers: Dict[str, str],
) -> StreamingResponse:
    bytes_needed = (end - start) + 1

    def iter_disk():
        sent = 0
        with open(fpath, "rb") as f:
            f.seek(start)
            while sent < bytes_needed:
                chunk = f.read(min(512 * 1024, bytes_needed - sent))
                if not chunk:
                    break
                yield chunk
                sent += len(chunk)

    return StreamingResponse(
        iter_disk(),
        status_code=status_code,
        media_type=content_type,
        headers=resp_headers,
    )


async def stream_mtproto_media(
    channel_id: str,
    msg_id: int,
    row: Dict[str, Any],
    request: Request,
) -> Response:
    media, total_size, content_type = await get_mtproto_media_info(
        channel_id, msg_id, row, force_refresh=False
    )

    range_header = request.headers.get("range")
    status_code = 200
    start = 0
    end = total_size - 1

    if range_header:
        parsed = _parse_range_header(range_header, total_size)
        if parsed is None:
            return Response(
                status_code=416,
                headers={"Content-Range": f"bytes */{total_size}"},
            )
        start, end = parsed
        status_code = 206

    bytes_needed = (end - start) + 1
    cache_key = f"{channel_id}:{msg_id}"
    etag = f'"{channel_id}-{msg_id}-{total_size}"'
    resp_headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(bytes_needed),
        "ETag": etag,
        "Cache-Control": "public, max-age=86400",
        "X-Accel-Buffering": "no",
    }
    if status_code == 206:
        resp_headers["Content-Range"] = f"bytes {start}-{end}/{total_size}"

    if request.method == "HEAD":
        return Response(
            status_code=status_code,
            media_type=content_type,
            headers=resp_headers,
        )

    # Fast Path 0: Serve directly from Termux local disk cache (zero Telegram wait!)
    disk_path = _get_valid_disk_cache(cache_key, total_size)
    if disk_path:
        return _stream_local_file_range(
            disk_path, start, end, status_code, content_type, resp_headers
        )

    # Fast Path 1: Small probe / header request inside Block 0 (iPhone Safari bytes=0-1 etc.)
    if start < MTPROTO_BLOCK_SIZE and end < MTPROTO_BLOCK_SIZE:
        blk0 = await _fetch_mtproto_block(channel_id, msg_id, row, media, total_size, 0)
        # Warm Block 1 in background so next Safari request hits RAM instantly
        if total_size > MTPROTO_BLOCK_SIZE and (cache_key, MTPROTO_BLOCK_SIZE) not in _block_cache:
            asyncio.create_task(
                _fetch_mtproto_block(
                    channel_id, msg_id, row, media, total_size, MTPROTO_BLOCK_SIZE
                )
            )
        return Response(
            content=blk0[start : end + 1],
            status_code=status_code,
            media_type=content_type,
            headers=resp_headers,
        )

    # Fast Path 2: Parallel 4-worker pipelined MTProto stream with shared 32 MB RAM block cache
    capture_to_disk = (
        start == 0
        and end == total_size - 1
        and total_size <= STREAM_CACHE_FILE_MAX_BYTES
    )

    async def iter_mtproto_parallel():
        aligned_start = (start // MTPROTO_BLOCK_SIZE) * MTPROTO_BLOCK_SIZE
        skip_first = start - aligned_start
        next_off = aligned_start
        sent = 0
        pending: "deque[Tuple[int, asyncio.Task]]" = deque()

        part_path = None
        part_file = None
        if capture_to_disk:
            try:
                part_path = f"{_disk_cache_path(cache_key)}.{uuid.uuid4().hex}.part"
                part_file = open(part_path, "wb")
            except OSError:
                part_path = None
                part_file = None

        def fill_window() -> None:
            nonlocal next_off
            prefetch_limit = min(total_size - 1, end + (2 * MTPROTO_BLOCK_SIZE))
            while len(pending) < MTPROTO_PREFETCH_BLOCKS and next_off <= prefetch_limit:
                off = next_off
                task = asyncio.create_task(
                    _fetch_mtproto_block(channel_id, msg_id, row, media, total_size, off)
                )
                pending.append((off, task))
                next_off += MTPROTO_BLOCK_SIZE

        try:
            fill_window()
            while pending and sent < bytes_needed:
                blk_off, task = pending.popleft()
                if blk_off > end:
                    break
                fill_window()
                data = await task
                if not data:
                    break

                if blk_off == aligned_start and skip_first > 0:
                    data = data[skip_first:]
                remaining = bytes_needed - sent
                if len(data) > remaining:
                    data = data[:remaining]
                if not data:
                    break

                if part_file is not None:
                    try:
                        part_file.write(data)
                    except OSError:
                        try:
                            part_file.close()
                        except Exception:
                            pass
                        part_file = None

                yield data
                sent += len(data)

            if part_file is not None:
                part_file.close()
                part_file = None
                if sent == total_size and part_path:
                    try:
                        os.replace(part_path, _disk_cache_path(cache_key))
                        part_path = None
                        _prune_disk_cache()
                    except OSError:
                        pass
        except (asyncio.CancelledError, GeneratorExit):
            return
        except Exception:
            return
        finally:
            if part_file is not None:
                try:
                    part_file.close()
                except Exception:
                    pass
            if part_path and os.path.exists(part_path):
                try:
                    os.remove(part_path)
                except OSError:
                    pass
            kept = 0
            for _, t in pending:
                if kept < 2:
                    kept += 1
                    continue
                if not t.done():
                    t.cancel()

    return StreamingResponse(
        iter_mtproto_parallel(),
        status_code=status_code,
        media_type=content_type,
        headers=resp_headers,
    )


# ==================== PORNHUB SHORTIES DIRECT FALLBACK ====================
def _extract_balanced_arrays(text: str, key_marker: str) -> List[List[Any]]:
    results: List[List[Any]] = []
    pos = 0
    while True:
        idx = text.find(key_marker, pos)
        if idx == -1:
            break
        colon_idx = text.find(":", idx + len(key_marker))
        arr_start = text.find("[", colon_idx if colon_idx != -1 else idx)
        if arr_start == -1 or arr_start - idx > 40:
            pos = idx + len(key_marker)
            continue
        depth = 0
        in_str = False
        esc = False
        arr_end = -1
        for i in range(arr_start, min(len(text), arr_start + 150000)):
            ch = text[i]
            if in_str:
                if esc:
                    esc = False
                elif ch == "\\":
                    esc = True
                elif ch == '"':
                    in_str = False
                continue
            if ch == '"':
                in_str = True
            elif ch == "[":
                depth += 1
            elif ch == "]":
                depth -= 1
                if depth == 0:
                    arr_end = i + 1
                    break
        if arr_end != -1:
            blob = text[arr_start:arr_end]
            try:
                parsed = json.loads(blob)
                if isinstance(parsed, list):
                    results.append(parsed)
            except Exception:
                pass
        pos = idx + len(key_marker)
    return results


def _parse_quality_num(raw_q: Any) -> int:
    if isinstance(raw_q, list):
        nums = [int(x) for x in raw_q if str(x).isdigit()]
        return max(nums) if nums else 0
    m = re.search(r"(\d{3,4})", str(raw_q or ""))
    return int(m.group(1)) if m else 0


def _collect_media_candidates(
    media_defs: List[Dict[str, Any]],
    session: requests.Session,
) -> List[Tuple[str, str, int]]:
    flat_entries: List[Dict[str, Any]] = []
    seen_remote = set()

    for entry in media_defs:
        if not isinstance(entry, dict):
            continue
        vurl = str(entry.get("videoUrl") or "").replace("\\/", "/").strip()
        if not vurl.startswith("http"):
            continue
        if entry.get("remote") is True and vurl not in seen_remote:
            seen_remote.add(vurl)
            try:
                r = session.get(vurl, timeout=15)
                if r.ok:
                    data = r.json()
                    if isinstance(data, list):
                        flat_entries.extend(x for x in data if isinstance(x, dict))
                        continue
            except Exception:
                continue
        flat_entries.append(entry)

    mp4_list: List[Tuple[str, str, int]] = []
    hls_list: List[Tuple[str, str, int]] = []
    seen_urls = set()

    for entry in flat_entries:
        vurl = str(entry.get("videoUrl") or "").replace("\\/", "/").strip()
        if not vurl.startswith("http") or vurl in seen_urls:
            continue
        seen_urls.add(vurl)
        fmt = str(entry.get("format") or "").lower()
        q = _parse_quality_num(entry.get("quality"))
        low_url = vurl.lower().split("?")[0]

        if fmt == "mp4" or low_url.endswith(".mp4"):
            mp4_list.append((vurl, "mp4", q))
        elif fmt == "hls" or ".m3u8" in vurl.lower():
            hls_list.append((vurl, "hls", q))

    mp4_list.sort(key=lambda item: item[2], reverse=True)
    hls_list.sort(key=lambda item: item[2], reverse=True)
    return mp4_list + hls_list


def _download_hls_with_ffmpeg(m3u8_url: str, out_mp4: str, referer: str) -> bool:
    if not shutil.which("ffmpeg"):
        return False
    hdrs = f"User-Agent: {BROWSER_UA}\r\nReferer: {referer}\r\n"
    attempts = [
        ["ffmpeg", "-y", "-headers", hdrs, "-i", m3u8_url, "-c", "copy", "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart", out_mp4],
        ["ffmpeg", "-y", "-headers", hdrs, "-i", m3u8_url, "-c", "copy", "-movflags", "+faststart", out_mp4],
    ]
    for cmd in attempts:
        try:
            proc = subprocess.run(cmd, capture_output=True, timeout=600)
            if proc.returncode == 0 and os.path.exists(out_mp4) and os.path.getsize(out_mp4) > 0:
                return True
        except Exception:
            continue
    return False


def download_pornhub_direct_fallback(
    ph_key: str,
    original_url: str,
    output_dir: str,
    cookies_path: Optional[str] = None,
) -> Tuple[str, Dict[str, Any]]:
    session = requests.Session()
    session.headers.update({
        "User-Agent": BROWSER_UA,
        "Referer": "https://www.pornhub.com/",
        "Accept-Language": "en-US,en;q=0.9",
    })
    session.cookies.set("accessAgeDisclaimerPH", "1", domain=".pornhub.com")

    if cookies_path and os.path.exists(cookies_path):
        try:
            jar = MozillaCookieJar(cookies_path)
            jar.load(ignore_discard=True, ignore_expires=True)
            session.cookies.update(jar)
        except Exception:
            pass

    page_candidates = [
        original_url,
        f"https://www.pornhub.com/embed/{ph_key}",
        f"https://www.pornhub.com/view_video.php?viewkey={ph_key}",
        f"https://www.pornhub.com/shorties/{ph_key}",
    ]
    seen_pages = set()
    ordered_pages = []
    for p in page_candidates:
        if p and p not in seen_pages:
            seen_pages.add(p)
            ordered_pages.append(p)

    all_media_defs: List[Dict[str, Any]] = []
    meta_title = ""
    meta_thumb = ""
    meta_uploader = ""
    last_err = ""

    for page_url in ordered_pages:
        try:
            resp = session.get(page_url, timeout=25)
            if not resp.ok or not resp.text:
                last_err = f"HTTP {resp.status_code} on {page_url}"
                continue
            page_html = resp.text

            if not meta_title:
                m_t = re.search(r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)', page_html, re.I)
                if not m_t:
                    m_t = re.search(r"<title[^>]*>([^<]+)</title>", page_html, re.I)
                if m_t:
                    cleaned_t = html_lib.unescape(m_t.group(1)).strip()
                    meta_title = re.sub(r"\s*[-|]\s*Pornhub(?:\.com)?\s*$", "", cleaned_t, flags=re.I).strip()

            if not meta_thumb:
                m_img = re.search(r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)', page_html, re.I)
                if m_img:
                    meta_thumb = html_lib.unescape(m_img.group(1)).strip()

            if not meta_uploader:
                m_u = re.search(r'"author"\s*:\s*\{[^{}]*"name"\s*:\s*"([^"]+)"', page_html, re.I)
                if not m_u:
                    m_u = re.search(r'/(?:model|pornstar|channels|users)/([A-Za-z0-9_.-]+)', page_html)
                if m_u:
                    meta_uploader = html_lib.unescape(m_u.group(1)).strip()

            arrays = _extract_balanced_arrays(page_html, '"mediaDefinitions"')
            for arr in arrays:
                all_media_defs.extend(x for x in arr if isinstance(x, dict))

            if all_media_defs:
                break
        except Exception as exc:
            last_err = str(exc)

    if not all_media_defs:
        raise RuntimeError(f"Pornhub mediaDefinitions not found ({last_err or 'no matching JSON'})")

    candidates = _collect_media_candidates(all_media_defs, session)
    if not candidates:
        raise RuntimeError("No playable MP4 or HLS stream URLs found in Pornhub page.")

    out_path = os.path.join(output_dir, f"ph_{ph_key}.mp4")

    for media_url, fmt, _ in candidates:
        if os.path.exists(out_path):
            try:
                os.remove(out_path)
            except Exception:
                pass

        if fmt == "mp4":
            try:
                with session.get(media_url, stream=True, timeout=180) as dl:
                    if not dl.ok:
                        last_err = f"MP4 HTTP {dl.status_code}"
                        continue
                    cl = int(dl.headers.get("Content-Length") or 0)
                    if cl > TG_UPLOAD_LIMIT_BYTES:
                        last_err = f"MP4 too large ({round(cl / (1024 * 1024), 1)} MB)"
                        continue
                    total = 0
                    too_big = False
                    with open(out_path, "wb") as f:
                        for chunk in dl.iter_content(chunk_size=1024 * 512):
                            if not chunk:
                                continue
                            total += len(chunk)
                            if total > TG_UPLOAD_LIMIT_BYTES:
                                too_big = True
                                break
                            f.write(chunk)
                    if not too_big and total > 0:
                        return out_path, {
                            "title": meta_title,
                            "thumbnail": meta_thumb,
                            "uploader": meta_uploader,
                        }
                    last_err = "Downloaded MP4 exceeded upload cap"
            except Exception as exc:
                last_err = str(exc)
        else:
            if _download_hls_with_ffmpeg(media_url, out_path, "https://www.pornhub.com/"):
                if os.path.getsize(out_path) <= TG_UPLOAD_LIMIT_BYTES:
                    return out_path, {
                        "title": meta_title,
                        "thumbnail": meta_thumb,
                        "uploader": meta_uploader,
                    }
                last_err = "HLS remuxed MP4 exceeded upload cap"

    raise RuntimeError(f"Pornhub direct fallback failed ({last_err or 'all streams failed'})")



# ==================== DISKWALA & DIRECT MEDIA STREAM RESOLVER ====================
def _collect_urls_from_json_tree(obj: Any, out_urls: List[str], meta: Dict[str, str]) -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            kl = str(k).lower()
            if isinstance(v, str):
                vs = v.strip()
                if not vs:
                    continue
                if vs.startswith("http://") or vs.startswith("https://"):
                    if any(t in kl for t in ("thumb", "poster", "image", "cover", "preview")):
                        if not meta.get("thumbnail"):
                            meta["thumbnail"] = vs
                    elif any(
                        t in kl
                        for t in (
                            "video",
                            "stream",
                            "download",
                            "play",
                            "hls",
                            "m3u8",
                            "mp4",
                            "file_url",
                            "fileurl",
                            "direct",
                            "src",
                            "url",
                            "link",
                        )
                    ) or re.search(r"\.(?:mp4|m3u8|mkv|mov|webm)(?:[?#]|$)", vs, re.I):
                        if not any(
                            bad in vs.lower()
                            for bad in (
                                "diskwala.com/app/",
                                "play.google.com",
                                "apple.com",
                                "t.me/",
                                "favicon",
                                ".png",
                                ".jpg",
                                ".jpeg",
                                ".webp",
                                ".svg",
                                ".css",
                                ".js",
                            )
                        ):
                            out_urls.append(vs)
                elif kl in ("title", "name", "filename", "file_name", "caption") and not meta.get("title"):
                    if len(vs) >= 2 and not vs.startswith("http"):
                        meta["title"] = vs
                elif kl in ("uploader", "author", "username", "owner", "channel") and not meta.get("uploader"):
                    if len(vs) >= 2 and not vs.startswith("http"):
                        meta["uploader"] = vs
            elif isinstance(v, (dict, list)):
                _collect_urls_from_json_tree(v, out_urls, meta)
    elif isinstance(obj, list):
        for item in obj:
            _collect_urls_from_json_tree(item, out_urls, meta)


def _download_direct_mp4_stream(
    media_url: str,
    out_path: str,
    session: Optional[requests.Session] = None,
    headers: Optional[Dict[str, str]] = None,
    progress_hook: Optional[Any] = None,
) -> bool:
    sess = session or requests.Session()
    req_headers = {"User-Agent": BROWSER_UA}
    if headers:
        req_headers.update(headers)
    t0 = time.time()
    with sess.get(media_url, headers=req_headers, stream=True, timeout=(20, 300), allow_redirects=True) as dl:
        if not dl.ok:
            raise RuntimeError(f"Direct stream HTTP {dl.status_code}")
        ctype = (dl.headers.get("Content-Type") or "").lower()
        if "text/html" in ctype or "application/json" in ctype:
            raise RuntimeError(f"Expected video stream, got {ctype}")
        total = int(dl.headers.get("Content-Length") or 0)
        if total > TG_UPLOAD_LIMIT_BYTES:
            lim_mb = TG_UPLOAD_LIMIT_BYTES // (1024 * 1024)
            raise HTTPException(
                status_code=413,
                detail=f"Video ({round(total / (1024 * 1024), 1)} MB) Telegram {lim_mb} MB limit se badi hai.",
            )
        done = 0
        with open(out_path, "wb") as f:
            for chunk in dl.iter_content(chunk_size=512 * 1024):
                if not chunk:
                    continue
                done += len(chunk)
                if done > TG_UPLOAD_LIMIT_BYTES:
                    lim_mb = TG_UPLOAD_LIMIT_BYTES // (1024 * 1024)
                    raise HTTPException(
                        status_code=413,
                        detail=f"Video Telegram {lim_mb} MB limit se badi hai.",
                    )
                f.write(chunk)
                if progress_hook is not None:
                    elapsed = max(0.1, time.time() - t0)
                    spd = done / elapsed
                    eta = int((total - done) / spd) if (total > done and spd > 0) else None
                    try:
                        progress_hook(
                            {
                                "status": "downloading",
                                "downloaded_bytes": done,
                                "total_bytes": total or None,
                                "speed": spd,
                                "eta": eta,
                            }
                        )
                    except Exception:
                        pass
        if done <= 0:
            raise RuntimeError("Empty stream downloaded")
        if progress_hook is not None:
            try:
                progress_hook({"status": "finished", "downloaded_bytes": done, "total_bytes": done})
            except Exception:
                pass
    return True


def _rank_media_candidate_urls(urls: List[str]) -> List[Tuple[str, str]]:
    seen = set()
    mp4s: List[Tuple[str, str]] = []
    hls: List[Tuple[str, str]] = []
    others: List[Tuple[str, str]] = []
    for raw in urls:
        u = html_lib.unescape(str(raw or "")).replace("\\/", "/").strip()
        if not u.startswith(("http://", "https://")) or u in seen:
            continue
        seen.add(u)
        low = u.lower()
        path_only = low.split("?")[0]
        if ".m3u8" in low:
            hls.append((u, "hls"))
        elif path_only.endswith(VIDEO_EXTS) or "mime=video" in low or "/download" in low or "videoplayback" in low:
            mp4s.append((u, "mp4"))
        else:
            others.append((u, "mp4"))
    return mp4s + hls + others


def download_diskwala_video(
    url: str,
    output_dir: str,
    cookies_path: Optional[str] = None,
    progress_hook: Optional[Any] = None,
) -> Tuple[str, Dict[str, Any]]:
    dw_id = extract_diskwala_id(url)
    session = requests.Session()
    base_headers = {
        "User-Agent": BROWSER_UA,
        "Referer": "https://www.diskwala.com/",
        "Origin": "https://www.diskwala.com",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
    }
    session.headers.update(base_headers)

    if cookies_path and os.path.exists(cookies_path):
        try:
            jar = MozillaCookieJar(cookies_path)
            jar.load(ignore_discard=True, ignore_expires=True)
            session.cookies.update(jar)
        except Exception:
            pass

    found_urls: List[str] = []
    meta: Dict[str, str] = {"title": "", "thumbnail": "", "uploader": "diskwala"}
    last_err = ""

    # 1) Optional external Diskwala extractor API (env: DISKWALA_API_URL + optional DISKWALA_API_KEY)
    if DISKWALA_API_URL:
        api_headers = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
        if DISKWALA_API_KEY:
            api_headers["x-api-key"] = DISKWALA_API_KEY
            api_headers["Authorization"] = f"Bearer {DISKWALA_API_KEY}"
        for method in ("POST", "GET"):
            try:
                if method == "POST":
                    r = session.post(
                        DISKWALA_API_URL,
                        json={"url": url, "id": dw_id},
                        headers=api_headers,
                        timeout=25,
                    )
                else:
                    sep = "&" if "?" in DISKWALA_API_URL else "?"
                    r = session.get(
                        f"{DISKWALA_API_URL}{sep}url={requests.utils.quote(url, safe='')}",
                        headers=api_headers,
                        timeout=25,
                    )
                if r.ok:
                    data = r.json()
                    _collect_urls_from_json_tree(data, found_urls, meta)
                    if found_urls:
                        break
            except Exception as exc:
                last_err = str(exc)

    # 2) Probe Diskwala public metadata/API endpoints
    if not found_urls and dw_id:
        api_endpoints = [
            f"https://udapi.diskwala.com/api/v1/file/{dw_id}",
            f"https://udapi.diskwala.com/api/file/{dw_id}",
            f"https://udapi.diskwala.com/file/{dw_id}",
            f"https://udapi.diskwala.com/api/v1/fileInfo?id={dw_id}",
            f"https://api.diskwala.com/api/v1/file/{dw_id}",
        ]
        for ep in api_endpoints:
            try:
                r = session.get(ep, timeout=15)
                if not r.ok or not r.text:
                    continue
                try:
                    data = r.json()
                    _collect_urls_from_json_tree(data, found_urls, meta)
                    if found_urls:
                        break
                except Exception:
                    continue
            except Exception as exc:
                last_err = str(exc)

    # 3) Probe the Diskwala web page HTML & embedded JSON/Next.js state
    if not found_urls:
        try:
            r = session.get(url, headers={**base_headers, "Accept": "text/html,application/xhtml+xml,*/*"}, timeout=20)
            if r.ok and r.text:
                page_html = r.text
                if not meta["title"]:
                    m_t = re.search(r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)', page_html, re.I)
                    if not m_t:
                        m_t = re.search(r"<title[^>]*>([^<]+)</title>", page_html, re.I)
                    if m_t:
                        t_clean = html_lib.unescape(m_t.group(1)).strip()
                        if t_clean.lower() not in ("diskwala", "disk wala"):
                            meta["title"] = t_clean
                if not meta["thumbnail"]:
                    m_img = re.search(r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)', page_html, re.I)
                    if m_img:
                        meta["thumbnail"] = html_lib.unescape(m_img.group(1)).strip()

                m_next = re.search(r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>', page_html, re.S | re.I)
                if m_next:
                    try:
                        _collect_urls_from_json_tree(json.loads(m_next.group(1)), found_urls, meta)
                    except Exception:
                        pass

                for m_url in re.findall(r'https?://[^\s"\'<>\\]+\.(?:mp4|m3u8)(?:\?[^\s"\'<>\\]*)?', page_html, re.I):
                    found_urls.append(m_url)
        except Exception as exc:
            last_err = str(exc)

    candidates = _rank_media_candidate_urls(found_urls)
    if not candidates:
        raise RuntimeError(
            "Diskwala direct stream extract nahi hua (Diskwala Play Integrity / app-only protected hai). "
            "Browser mein video download karke 'Upload File' tab se dalein, ya Chrome F12 Network tab se .mp4/.m3u8 link copy karke paste karein"
            + (f" ({last_err[:100]})" if last_err else ".")
        )

    out_path = os.path.join(output_dir, f"dw_{dw_id or uuid.uuid4().hex[:8]}.mp4")
    for media_url, fmt in candidates:
        if os.path.exists(out_path):
            try:
                os.remove(out_path)
            except OSError:
                pass
        if fmt == "mp4":
            try:
                if _download_direct_mp4_stream(
                    media_url,
                    out_path,
                    session=session,
                    headers={"Referer": "https://www.diskwala.com/"},
                    progress_hook=progress_hook,
                ):
                    return out_path, {
                        "title": meta.get("title") or f"Diskwala {dw_id}".strip(),
                        "thumbnail": meta.get("thumbnail") or "",
                        "uploader": meta.get("uploader") or "diskwala",
                    }
            except HTTPException:
                raise
            except Exception as exc:
                last_err = str(exc)
        else:
            try:
                dl_path, info = _run_ytdlp_single(
                    media_url,
                    output_dir,
                    "diskwala",
                    cookies_path=cookies_path,
                    progress_hook=progress_hook,
                )
                if meta.get("title") and not info.get("title"):
                    info["title"] = meta["title"]
                if meta.get("thumbnail") and not info.get("thumbnail"):
                    info["thumbnail"] = meta["thumbnail"]
                return dl_path, info
            except Exception as exc:
                last_err = str(exc)
                if _download_hls_with_ffmpeg(media_url, out_path, "https://www.diskwala.com/"):
                    if os.path.getsize(out_path) <= TG_UPLOAD_LIMIT_BYTES:
                        return out_path, {
                            "title": meta.get("title") or f"Diskwala {dw_id}".strip(),
                            "thumbnail": meta.get("thumbnail") or "",
                            "uploader": meta.get("uploader") or "diskwala",
                        }

    raise RuntimeError(
        f"Diskwala stream download nahi hua ({last_err or 'all stream links failed'}). "
        "Please 'Upload File' tab se upload karein."
    )


def _is_direct_video_file_url(url: str) -> bool:
    low_path = (urlparse(url).path or "").lower()
    return low_path.endswith(VIDEO_EXTS)

def _is_direct_hls_url(url: str) -> bool:
    low = (url or "").lower()
    return ".m3u8" in low


def _base36_encode(num: int, radix: int) -> str:
    chars = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
    if num == 0:
        return "0"
    if radix < 2 or radix > len(chars):
        return str(num)
    out = []
    n = abs(num)
    while n > 0:
        n, rem = divmod(n, radix)
        out.append(chars[rem])
    return "".join(reversed(out))


def _unpack_js_packer_blocks(html_text: str) -> str:
    """Unpack Dean Edwards eval(function(p,a,c,k,e,d)...) blocks used by embed hosts."""
    unpacked_parts: List[str] = []
    pattern = re.compile(
        r"eval\(function\(p,a,c,k,e,[dr]\)\{.*?\}\(\s*'((?:\\.|[^'\\])*)'\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*'((?:\\.|[^'\\])*)'\.split\('\|'\)",
        re.S,
    )
    for m in pattern.finditer(html_text or ""):
        try:
            payload = m.group(1).replace("\\'", "'").replace("\\\\", "\\")
            radix = int(m.group(2))
            count = int(m.group(3))
            symtab = m.group(4).split("|")

            def _repl(tok_match):
                word = tok_match.group(0)
                try:
                    idx = int(word, radix) if radix <= 36 else -1
                except ValueError:
                    idx = -1
                if 0 <= idx < len(symtab) and symtab[idx]:
                    return symtab[idx]
                return word

            if radix <= 36:
                unpacked = re.sub(r"\b[0-9a-zA-Z]+\b", _repl, payload)
            else:
                # Base-62 style lookup table
                lookup = {}
                for i in range(min(count, len(symtab))):
                    if symtab[i]:
                        lookup[_base36_encode(i, radix)] = symtab[i]
                unpacked = re.sub(r"\b[0-9a-zA-Z]+\b", lambda tm: lookup.get(tm.group(0), tm.group(0)), payload)
            unpacked_parts.append(unpacked)
        except Exception:
            continue
    return "\n".join(unpacked_parts)


def _extract_stream_urls_from_text(text: str, base_url: str, out_urls: List[str]) -> None:
    if not text:
        return
    normalized = html_lib.unescape(text).replace("\\/", "/")

    # 1. Explicit full .m3u8 / .mp4 URLs
    for m in re.findall(r'https?://[^\s"\'<>\\)\]]+\.(?:m3u8|mp4|mkv|webm)(?:\?[^\s"\'<>\\)\]]*)?', normalized, re.I):
        out_urls.append(m.rstrip(",;"))

    # 2. JSON / JS key-value stream fields (handles signed URLs without .mp4/.m3u8 suffix)
    for m in re.findall(
        r'(?:["\']?(?:streaming_url|stream_url|video_url|videoUrl|file|hls|src|source|playback_url|play_url)["\']?\s*[:=]\s*["\'])([^"\']+)(?:["\'])',
        normalized,
        re.I,
    ):
        cand = m.strip()
        if not cand or cand.startswith("data:"):
            continue
        if cand.startswith("//"):
            cand = "https:" + cand
        elif cand.startswith("/"):
            cand = urljoin(base_url, cand)
        if cand.startswith(("http://", "https://")):
            low = cand.lower()
            if any(k in low for k in (".m3u8", ".mp4", "master", "playlist", "stream", "video", "/hls/", "mime=video")):
                if not any(bad in low for bad in (".png", ".jpg", ".jpeg", ".webp", ".svg", ".css", ".js", ".vtt", ".srt", "favicon")):
                    out_urls.append(cand)

    # 3. HTML <source src="..."> and <video src="...">
    for m in re.findall(r'<(?:source|video)[^>]+src=["\']([^"\']+)["\']', normalized, re.I):
        cand = m.strip()
        if cand.startswith("//"):
            cand = "https:" + cand
        elif cand.startswith("/"):
            cand = urljoin(base_url, cand)
        if cand.startswith(("http://", "https://")):
            out_urls.append(cand)


def _extract_page_meta(page_html: str, host: str, meta: Dict[str, str]) -> None:
    if not page_html:
        return
    if not meta.get("title"):
        m_t = re.search(r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)', page_html, re.I)
        if not m_t:
            m_t = re.search(r"<title[^>]*>([^<]+)</title>", page_html, re.I)
        if m_t:
            t = html_lib.unescape(m_t.group(1)).strip()
            t = re.sub(r"^Watch\s+", "", t, flags=re.I).strip()
            if t and t.lower() not in (host.lower(), "vidara", "watch"):
                meta["title"] = t
    if not meta.get("thumbnail"):
        m_img = re.search(r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)', page_html, re.I)
        if not m_img:
            m_img = re.search(r'poster=["\']([^"\']+)["\']', page_html, re.I)
        if m_img:
            img_u = html_lib.unescape(m_img.group(1)).strip()
            if img_u.startswith(("http://", "https://")):
                meta["thumbnail"] = img_u


def download_generic_embed_fallback(
    url: str,
    output_dir: str,
    cookies_path: Optional[str] = None,
    progress_hook: Optional[Any] = None,
) -> Tuple[str, Dict[str, Any]]:
    parsed = urlparse(url)
    host = (parsed.netloc or "").lower()
    origin = f"{parsed.scheme or 'https'}://{host}" if host else ""
    referer = f"{origin}/" if origin else url

    session = requests.Session()
    req_headers = {
        "User-Agent": BROWSER_UA,
        "Referer": referer,
        "Origin": origin,
        "Accept": "text/html,application/xhtml+xml,application/json,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }
    session.headers.update(req_headers)

    if cookies_path and os.path.exists(cookies_path):
        try:
            jar = MozillaCookieJar(cookies_path)
            jar.load(ignore_discard=True, ignore_expires=True)
            session.cookies.update(jar)
        except Exception:
            pass

    found_urls: List[str] = []
    meta: Dict[str, str] = {"title": "", "thumbnail": "", "uploader": host.replace("www.", "").split(".")[0] or "video"}
    last_err = ""

    # 1) Vidara-specific API & embed endpoints (vidara.to / vidara.so)
    if "vidara." in host:
        m_code = re.search(r"/(?:v|e|d|embed|watch)/([A-Za-z0-9_-]{6,32})", parsed.path or "", re.I)
        if m_code:
            code = m_code.group(1)
            vidara_apis = [
                f"{origin}/api/stream?filecode={code}",
                f"{origin}/api/v1/stream?filecode={code}",
                f"{origin}/api/stream/{code}",
                f"{origin}/api/file/{code}",
                f"{origin}/api/video/{code}",
            ]
            for ep in vidara_apis:
                try:
                    r = session.get(
                        ep,
                        headers={**req_headers, "Referer": url, "Accept": "application/json, text/plain, */*"},
                        timeout=15,
                    )
                    if not r.ok or not r.text:
                        continue
                    try:
                        data = r.json()
                        _collect_urls_from_json_tree(data, found_urls, meta)
                    except Exception:
                        _extract_stream_urls_from_text(r.text, ep, found_urls)
                    if found_urls:
                        break
                except Exception as exc:
                    last_err = str(exc)

            # Also try embed page if /v/ was given
            if not found_urls and "/e/" not in (parsed.path or "").lower():
                try:
                    embed_url = f"{origin}/e/{code}"
                    r = session.get(embed_url, timeout=20)
                    if r.ok and r.text:
                        _extract_page_meta(r.text, host, meta)
                        unpacked = _unpack_js_packer_blocks(r.text)
                        _extract_stream_urls_from_text(r.text + "\n" + unpacked, embed_url, found_urls)
                except Exception as exc:
                    last_err = str(exc)

    # 2) Fetch the target URL HTML + unpack JS + inspect 1-level iframes
    if not found_urls:
        try:
            r = session.get(url, timeout=20)
            if r.ok and r.text:
                page_html = r.text
                _extract_page_meta(page_html, host, meta)
                unpacked = _unpack_js_packer_blocks(page_html)
                _extract_stream_urls_from_text(page_html + "\n" + unpacked, url, found_urls)

                if not found_urls:
                    iframes = re.findall(r'<iframe[^>]+src=["\']([^"\']+)["\']', page_html, re.I)
                    for ifr in iframes[:2]:
                        ifr_u = urljoin(url, html_lib.unescape(ifr.strip()))
                        if not ifr_u.startswith(("http://", "https://")) or ifr_u == url:
                            continue
                        try:
                            ir = session.get(ifr_u, headers={**req_headers, "Referer": url}, timeout=15)
                            if ir.ok and ir.text:
                                _extract_page_meta(ir.text, host, meta)
                                i_unpacked = _unpack_js_packer_blocks(ir.text)
                                _extract_stream_urls_from_text(ir.text + "\n" + i_unpacked, ifr_u, found_urls)
                                if found_urls:
                                    break
                        except Exception:
                            continue
            else:
                last_err = f"HTTP {r.status_code}"
        except Exception as exc:
            last_err = str(exc)

    candidates = _rank_media_candidate_urls(found_urls)
    if not candidates:
        raise RuntimeError(
            f"Unsupported site ({host}): direct .m3u8/.mp4 stream extract nahi hua"
            + (f" ({last_err[:80]})" if last_err else "")
            + ". Chrome tab mein F12 -> Network -> 'm3u8' ya 'mp4' filter karke stream URL copy & paste karein."
        )

    stream_headers = {
        "User-Agent": BROWSER_UA,
        "Referer": url,
        "Origin": origin,
        "Accept-Language": "en-US,en;q=0.9",
    }
    out_path = os.path.join(output_dir, f"embed_{uuid.uuid4().hex[:8]}.mp4")

    for media_url, fmt in candidates:
        if os.path.exists(out_path):
            try:
                os.remove(out_path)
            except OSError:
                pass
        if fmt == "mp4":
            try:
                if _download_direct_mp4_stream(
                    media_url,
                    out_path,
                    session=session,
                    headers=stream_headers,
                    progress_hook=progress_hook,
                ):
                    return out_path, {
                        "title": meta.get("title") or host,
                        "thumbnail": meta.get("thumbnail") or "",
                        "uploader": meta.get("uploader") or host,
                    }
            except HTTPException:
                raise
            except Exception as exc:
                last_err = str(exc)
        else:
            try:
                dl_path, info = _run_ytdlp_single(
                    media_url,
                    output_dir,
                    "other",
                    cookies_path=cookies_path,
                    progress_hook=progress_hook,
                    extra_headers=stream_headers,
                )
                if meta.get("title") and not info.get("title"):
                    info["title"] = meta["title"]
                if meta.get("thumbnail") and not info.get("thumbnail"):
                    info["thumbnail"] = meta["thumbnail"]
                if meta.get("uploader") and not info.get("uploader"):
                    info["uploader"] = meta["uploader"]
                return dl_path, info
            except Exception as exc:
                last_err = str(exc)
                if _download_hls_with_ffmpeg(media_url, out_path, url):
                    if os.path.getsize(out_path) <= TG_UPLOAD_LIMIT_BYTES:
                        return out_path, {
                            "title": meta.get("title") or host,
                            "thumbnail": meta.get("thumbnail") or "",
                            "uploader": meta.get("uploader") or host,
                        }

    raise RuntimeError(f"Extracted stream download nahi hua ({last_err[:160]}).")


# ==================== DOWNLOADERS (yt-dlp + gallery-dl) ====================
def _run_ytdlp_single(
    target_url: str,
    output_dir: str,
    platform: str,
    cookies_path: Optional[str] = None,
    progress_hook: Optional[Any] = None,
    extra_headers: Optional[Dict[str, str]] = None,
) -> Tuple[str, Dict[str, Any]]:
    ydl_opts: Dict[str, Any] = {
        "outtmpl": os.path.join(output_dir, "%(id)s.%(ext)s"),
        "format": (
            "bestvideo[ext=mp4][vcodec^=avc1]+bestaudio[ext=m4a]/"
            "best[ext=mp4][vcodec^=avc1]/"
            "bestvideo[ext=mp4]+bestaudio[ext=m4a]/"
            "best[ext=mp4]/best"
        ),
        "merge_output_format": "mp4",
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "nocolor": True,
        "retries": 3,
        "socket_timeout": 30,
    }
    if platform == "pornhub":
        ydl_opts["http_headers"] = {
            "User-Agent": BROWSER_UA,
            "Referer": "https://www.pornhub.com/",
            "Accept-Language": "en-US,en;q=0.9",
        }
    elif platform == "diskwala":
        ydl_opts["http_headers"] = {
            "User-Agent": BROWSER_UA,
            "Referer": "https://www.diskwala.com/",
            "Accept-Language": "en-US,en;q=0.9",
        }
    if extra_headers:
        merged_hdrs = dict(ydl_opts.get("http_headers") or {})
        merged_hdrs.update(extra_headers)
        ydl_opts["http_headers"] = merged_hdrs
    if cookies_path and os.path.exists(cookies_path):
        ydl_opts["cookiefile"] = cookies_path
    if progress_hook is not None:
        ydl_opts["progress_hooks"] = [progress_hook]

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(target_url, download=True)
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


def download_video_with_ytdlp(
    url: str,
    output_dir: str,
    platform: str,
    cookies_path: Optional[str] = None,
    progress_hook: Optional[Any] = None,
) -> Tuple[str, Dict[str, Any]]:
    if platform == "diskwala":
        return download_diskwala_video(
            url, output_dir, cookies_path=cookies_path, progress_hook=progress_hook
        )

    if _is_direct_video_file_url(url):
        ext = Path(urlparse(url).path).suffix.lower() or ".mp4"
        out_path = os.path.join(output_dir, f"direct_{uuid.uuid4().hex[:8]}{ext}")
        try:
            if _download_direct_mp4_stream(url, out_path, progress_hook=progress_hook):
                stem = Path(urlparse(url).path).stem or "Direct Video"
                return out_path, {"title": stem, "thumbnail": "", "uploader": platform}
        except HTTPException:
            raise
        except Exception:
            pass

    if platform == "pornhub":
        ph_key = extract_pornhub_key(url)
        if ph_key:
            is_shortie = "/shorties/" in url.lower()
            raw_targets = (
                [
                    f"https://www.pornhub.com/embed/{ph_key}",
                    f"https://www.pornhub.com/view_video.php?viewkey={ph_key}",
                    url,
                ]
                if is_shortie
                else [
                    url,
                    f"https://www.pornhub.com/embed/{ph_key}",
                    f"https://www.pornhub.com/view_video.php?viewkey={ph_key}",
                ]
            )
            seen = set()
            targets = [t for t in raw_targets if t and not (t in seen or seen.add(t))]

            last_exc: Optional[Exception] = None
            for target in targets:
                try:
                    return _run_ytdlp_single(target, output_dir, platform, cookies_path=cookies_path, progress_hook=progress_hook)
                except Exception as exc:
                    last_exc = exc

            try:
                return download_pornhub_direct_fallback(ph_key, url, output_dir, cookies_path=cookies_path)
            except Exception as fb_exc:
                raise RuntimeError(f"yt-dlp error: {last_exc}; fallback error: {fb_exc}")

    try:
        return _run_ytdlp_single(url, output_dir, platform, cookies_path=cookies_path, progress_hook=progress_hook)
    except Exception as ytdlp_exc:
        if _is_direct_hls_url(url):
            out_path = os.path.join(output_dir, f"hls_{uuid.uuid4().hex[:8]}.mp4")
            p_u = urlparse(url)
            hls_ref = f"{p_u.scheme or 'https'}://{p_u.netloc}/" if p_u.netloc else url
            if _download_hls_with_ffmpeg(url, out_path, hls_ref):
                return out_path, {"title": Path(p_u.path).stem or "HLS Video", "thumbnail": "", "uploader": platform}
        if platform == "other":
            err_low = strip_ansi(ytdlp_exc).lower()
            if "unsupported url" in err_low or "no video" in err_low or "vidara." in (urlparse(url).netloc or "").lower():
                return download_generic_embed_fallback(
                    url, output_dir, cookies_path=cookies_path, progress_hook=progress_hook
                )
        raise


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
    target_channel = resolve_telegram_channel_id(category, platform=platform, source_url=url)

    total = len(image_files)
    saved_items: List[Dict[str, Any]] = []

    for idx, img_path in enumerate(image_files, start=1):
        slide_title = f"{base_title} ({idx}/{total})" if total > 1 else base_title
        base_caption = f"{username} | {category} | {slide_title}"
        tg_caption = format_telegram_caption(base_caption, url)
        tg_file_id, msg_id = upload_file_to_telegram(
            img_path, caption=tg_caption, is_image=True, channel_id=target_channel
        )
        tg_link = build_tg_channel_link(target_channel, message_id=msg_id)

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
            "tg_message_link": tg_link,
            "thumbnail_url": public_img_url,
            "video_url": public_img_url,
            "media_type": "image",
        }
        inserted = safe_insert_user_reel(row)
        saved_items.append(attach_telegram_links(inserted, target_channel, message_id=msg_id))

    return {
        "status": "ok",
        "media_type": "image",
        "count": len(saved_items),
        "reel": saved_items[0],
        "items": saved_items,
    }


def _finalize_uploaded_file(
    local_path: str,
    tmpdir: str,
    filename: str,
    content_type: Optional[str],
    is_image: bool,
    safe_user_id: str,
    safe_category: str,
    username: str,
    title: Optional[str],
    progress_cb: Optional[Any] = None,
    stage_cb: Optional[Any] = None,
) -> Dict[str, Any]:
    local_thumb: Optional[str] = None
    if not is_image:
        if stage_cb:
            stage_cb("optimizing", 18, "Video optimize (faststart) ho rahi hai...")
        _log("Optimizing uploaded video for faststart...")
        local_path = optimize_video_for_fast_stream(local_path, tmpdir)
        thumb_jpg = os.path.join(tmpdir, "thumb.jpg")
        if extract_video_thumbnail_ffmpeg(local_path, thumb_jpg):
            local_thumb = thumb_jpg

    fallback_title = Path(filename or ("Photo" if is_image else "Video")).stem
    final_title = clean_caption(title or fallback_title, username, fallback=fallback_title)
    base_caption = f"{username} | {safe_category} | {final_title}"
    tg_caption = format_telegram_caption(base_caption, "")
    target_channel = resolve_telegram_channel_id(safe_category)

    if stage_cb:
        stage_cb("uploading", 32 if not is_image else 20, "Telegram par upload shuru ho raha hai...")
    try:
        tg_file_id, msg_id = upload_file_to_telegram(
            local_path,
            caption=tg_caption,
            is_image=is_image,
            channel_id=target_channel,
            thumb_path=local_thumb,
            progress_cb=progress_cb,
        )
    except HTTPException:
        raise
    except Exception as tg_err:
        raise HTTPException(status_code=502, detail=f"Telegram upload error: {tg_err}")

    tg_link = build_tg_channel_link(target_channel, message_id=msg_id)
    thumb_url = ""
    video_url = ""
    if is_image:
        try:
            thumb_url = upload_to_supabase_storage(
                local_path, folder="photos", explicit_content_type=content_type
            )
            video_url = thumb_url
        except Exception:
            thumb_url = ""
    elif local_thumb:
        try:
            thumb_url = upload_to_supabase_storage(local_thumb, folder="covers")
        except Exception:
            thumb_url = ""

    if stage_cb:
        stage_cb("saving", 95, "Database mein save ho raha hai...")
    row = {
        "user_id": safe_user_id,
        "source_url": "",
        "ig_username": username,
        "ai_title": final_title,
        "category": safe_category,
        "tg_file_id": tg_file_id,
        "tg_message_link": tg_link,
        "thumbnail_url": thumb_url,
        "video_url": video_url,
        "media_type": "image" if is_image else "video",
    }
    inserted = safe_insert_user_reel(row)
    saved = attach_telegram_links(inserted, target_channel, message_id=msg_id)
    return {"status": "ok", "media_type": "image" if is_image else "video", "reel": saved}


# ==================== ASYNC BACKGROUND JOBS & LIVE PROGRESS ====================
_jobs_lock = threading.Lock()
_jobs: Dict[str, Dict[str, Any]] = {}
JOBS_MAX = 80
JOB_TTL_SECONDS = 3600  # Keep completed jobs for 1 hour


def _prune_jobs_unlocked(now: float) -> None:
    expired = [
        jid for jid, job in _jobs.items()
        if job.get("status") in ("done", "error")
        and (now - float(job.get("updated_at") or 0)) > JOB_TTL_SECONDS
    ]
    for jid in expired:
        _jobs.pop(jid, None)
    if len(_jobs) > JOBS_MAX:
        oldest = sorted(_jobs.items(), key=lambda kv: float(kv[1].get("updated_at") or 0))
        for jid, _ in oldest[: len(_jobs) - JOBS_MAX]:
            _jobs.pop(jid, None)


def _create_job(kind: str, label: str, category: str = "General", dedup_key: str = "") -> Dict[str, Any]:
    now = time.time()
    job_id = uuid.uuid4().hex[:12]
    job = {
        "job_id": job_id,
        "kind": kind,
        "dedup_key": dedup_key,
        "label": (label or "")[:140],
        "category": category,
        "status": "queued",
        "stage": "queued",
        "progress": 2,
        "message": "Queue mein hai...",
        "speed": "",
        "eta": "",
        "bytes_done": 0,
        "bytes_total": 0,
        "reel": None,
        "items": None,
        "error": "",
        "created_at": now,
        "updated_at": now,
    }
    with _jobs_lock:
        _prune_jobs_unlocked(now)
        _jobs[job_id] = job
        return dict(job)


def _find_active_job_by_key(dedup_key: str) -> Optional[Dict[str, Any]]:
    if not dedup_key:
        return None
    with _jobs_lock:
        for job in _jobs.values():
            if job.get("dedup_key") == dedup_key and job.get("status") in ("queued", "running"):
                return dict(job)
    return None


def _update_job(job_id: str, **fields: Any) -> None:
    with _jobs_lock:
        job = _jobs.get(job_id)
        if not job:
            return
        if "progress" in fields and fields["progress"] is not None:
            fields["progress"] = max(0, min(100, int(fields["progress"])))
        job.update(fields)
        job["updated_at"] = time.time()


def _get_job(job_id: str) -> Optional[Dict[str, Any]]:
    with _jobs_lock:
        job = _jobs.get(str(job_id))
        if not job:
            return None
        out = dict(job)
        out.pop("dedup_key", None)
        return out


def _list_jobs(limit: int = 20) -> List[Dict[str, Any]]:
    with _jobs_lock:
        items = sorted(_jobs.values(), key=lambda j: float(j.get("created_at") or 0), reverse=True)[:limit]
        result = []
        for job in items:
            out = dict(job)
            out.pop("dedup_key", None)
            result.append(out)
        return result


def _fmt_mb(num: float) -> str:
    return f"{num / (1024 * 1024):.1f} MB"


def _make_ytdlp_progress_hook(job_id: str):
    last_ts = [0.0]
    last_pct = [5]

    def hook(d: Dict[str, Any]) -> None:
        status = str(d.get("status") or "").lower()
        now = time.time()
        if status == "downloading":
            total = float(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
            done = float(d.get("downloaded_bytes") or 0)
            ratio = (done / total) if total > 0 else 0.0
            calc_pct = int(5 + ratio * 42)  # 5% -> 47%
            pct = max(last_pct[0], min(47, calc_pct))
            if pct == last_pct[0] and (now - last_ts[0]) < 0.35:
                return
            last_pct[0] = pct
            last_ts[0] = now
            spd = float(d.get("speed") or 0)
            eta = d.get("eta")
            spd_txt = f"{spd / (1024 * 1024):.1f} MB/s" if spd > 0 else ""
            eta_txt = f"{int(eta)}s" if eta is not None else ""
            if total > 0:
                msg = f"Download {int(ratio * 100)}% ({_fmt_mb(done)} / {_fmt_mb(total)})"
            else:
                msg = f"Downloading... ({_fmt_mb(done)})"
            _update_job(
                job_id,
                status="running",
                stage="downloading",
                progress=pct,
                message=msg,
                speed=spd_txt,
                eta=eta_txt,
                bytes_done=int(done),
                bytes_total=int(total),
            )
        elif status == "finished":
            _update_job(
                job_id,
                status="running",
                stage="downloading",
                progress=max(last_pct[0], 47),
                message="Stream downloaded, merge/next step...",
                speed="",
                eta="",
            )

    return hook


def _make_tg_progress_cb(job_id: str, start_pct: int = 56, end_pct: int = 93):
    last_ts = [0.0]
    last_pct = [start_pct]

    def cb(current: int, total: int) -> None:
        now = time.time()
        ratio = (current / total) if total and total > 0 else 0.0
        calc_pct = int(start_pct + ratio * (end_pct - start_pct))
        pct = max(last_pct[0], min(end_pct, calc_pct))
        if pct == last_pct[0] and (now - last_ts[0]) < 0.35 and (not total or current < total):
            return
        last_pct[0] = pct
        last_ts[0] = now
        if total and total > 0:
            msg = f"Telegram upload {int(ratio * 100)}% ({_fmt_mb(current)} / {_fmt_mb(total)})"
        else:
            msg = f"Telegram upload... ({_fmt_mb(current)})"
        _update_job(
            job_id,
            status="running",
            stage="uploading",
            progress=pct,
            message=msg,
            speed="",
            eta="",
            bytes_done=int(current or 0),
            bytes_total=int(total or 0),
        )

    return cb


def _run_process_reel_job(job_id: str, url: str, user_id: str, category: str, title: Optional[str]) -> None:
    try:
        platform = detect_platform(url)
        target_channel = resolve_telegram_channel_id(category, platform=platform, source_url=url)
        _update_job(
            job_id,
            status="running",
            stage="downloading",
            progress=5,
            message=f"{platform.title()} se video fetch ho rahi hai...",
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            cookies_path = write_platform_cookies(platform, tmpdir)
            yt_hook = _make_ytdlp_progress_hook(job_id)

            try:
                if platform == "tiktok" and re.search(r"/photo/\d+", url, re.I):
                    _update_job(job_id, stage="downloading", progress=25, message="Photos download ho rahi hain...")
                    res_photo = process_photo_post_via_gallery_dl(
                        url=url,
                        user_id=user_id,
                        category=category,
                        custom_title=title,
                        platform=platform,
                        cookies_path=cookies_path,
                        tmpdir=tmpdir,
                    )
                    _update_job(
                        job_id,
                        status="done",
                        stage="done",
                        progress=100,
                        message="Photos save ho gayi!",
                        reel=res_photo.get("reel"),
                        items=res_photo.get("items"),
                    )
                    return

                _log(f"[Job {job_id}] Downloading ({platform}): {url}")
                video_path, info = download_video_with_ytdlp(
                    url, tmpdir, platform=platform, cookies_path=cookies_path, progress_hook=yt_hook
                )
            except HTTPException as he:
                _update_job(job_id, status="error", stage="error", progress=100, error=str(he.detail), message=str(he.detail))
                return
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
                        _update_job(job_id, stage="downloading", progress=30, message="Photos try ho rahi hain...")
                        res_photo = process_photo_post_via_gallery_dl(
                            url=url,
                            user_id=user_id,
                            category=category,
                            custom_title=title,
                            platform=platform,
                            cookies_path=cookies_path,
                            tmpdir=tmpdir,
                        )
                        _update_job(
                            job_id,
                            status="done",
                            stage="done",
                            progress=100,
                            message="Photos save ho gayi!",
                            reel=res_photo.get("reel"),
                            items=res_photo.get("items"),
                        )
                        return
                    except HTTPException as he:
                        _update_job(job_id, status="error", stage="error", progress=100, error=str(he.detail), message=str(he.detail))
                        return
                    except Exception as gdl_err:
                        err_msg = f"Video aur Photo dono download nahi ho sake: {gdl_err}"
                        _update_job(job_id, status="error", stage="error", progress=100, error=err_msg, message=err_msg)
                        return
                err_msg = f"Download failed: {strip_ansi(ytdlp_err)[:350]}"
                _update_job(job_id, status="error", stage="error", progress=100, error=err_msg, message=err_msg)
                return

            _update_job(job_id, stage="optimizing", progress=50, message="Video optimize (faststart) ho rahi hai...", speed="", eta="")
            video_path = optimize_video_for_fast_stream(video_path, tmpdir)

            _update_job(job_id, stage="thumbnail", progress=54, message="Thumbnail ban raha hai...")
            thumb_jpg = os.path.join(tmpdir, "thumb.jpg")
            local_thumb: Optional[str] = None
            thumb_headers = (
                {"User-Agent": BROWSER_UA, "Referer": "https://www.pornhub.com/"}
                if platform == "pornhub"
                else None
            )
            if extract_video_thumbnail_ffmpeg(video_path, thumb_jpg):
                local_thumb = thumb_jpg
            elif info.get("thumbnail"):
                local_thumb = download_remote_thumbnail(
                    str(info["thumbnail"]), tmpdir, headers=thumb_headers
                )

            username = pick_best_username(info, url, platform)
            raw_title_text = (title or info.get("title") or info.get("description") or "").strip()
            raw_title = raw_title_text.splitlines()[0] if raw_title_text else ""
            final_title = clean_caption(raw_title, username, fallback=f"{platform.title()} Video")

            base_caption = f"{username} | {category} | {final_title}"
            tg_caption = format_telegram_caption(base_caption, url)
            tg_cb = _make_tg_progress_cb(job_id, start_pct=56, end_pct=93)
            _update_job(job_id, stage="uploading", progress=56, message="Telegram par upload shuru ho raha hai...")
            try:
                tg_file_id, msg_id = upload_file_to_telegram(
                    video_path,
                    caption=tg_caption,
                    is_image=False,
                    channel_id=target_channel,
                    thumb_path=local_thumb,
                    progress_cb=tg_cb,
                )
            except HTTPException as he:
                _update_job(job_id, status="error", stage="error", progress=100, error=str(he.detail), message=str(he.detail))
                return
            except Exception as tg_err:
                err_msg = f"Telegram upload error: {tg_err}"
                _update_job(job_id, status="error", stage="error", progress=100, error=err_msg, message=err_msg)
                return

            _update_job(job_id, stage="saving", progress=95, message="Database mein save ho raha hai...")
            tg_link = build_tg_channel_link(target_channel, message_id=msg_id)
            thumb_url = ""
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
                "tg_message_link": tg_link,
                "thumbnail_url": thumb_url,
                "video_url": "",
                "media_type": "video",
            }
            inserted = safe_insert_user_reel(row)
            saved = attach_telegram_links(inserted, target_channel, message_id=msg_id)
            _log(f"[Job {job_id}] Saved reel #{saved.get('id')} ({category})")
            _update_job(
                job_id,
                status="done",
                stage="done",
                progress=100,
                message="Saved successfully!",
                reel=saved,
            )
    except HTTPException as he:
        _update_job(job_id, status="error", stage="error", progress=100, error=str(he.detail), message=str(he.detail))
    except Exception as exc:
        err_msg = f"Process failed: {str(exc)[:250]}"
        _update_job(job_id, status="error", stage="error", progress=100, error=err_msg, message=err_msg)


def _run_upload_file_job(
    job_id: str,
    local_path: str,
    tmpdir: str,
    filename: str,
    content_type: Optional[str],
    is_image: bool,
    safe_user_id: str,
    safe_category: str,
    username: str,
    title: Optional[str],
) -> None:
    try:
        tg_cb = _make_tg_progress_cb(job_id, start_pct=20 if is_image else 32, end_pct=93)

        def stage_cb(stage: str, pct: int, msg: str) -> None:
            _update_job(job_id, status="running", stage=stage, progress=pct, message=msg)

        res = _finalize_uploaded_file(
            local_path=local_path,
            tmpdir=tmpdir,
            filename=filename,
            content_type=content_type,
            is_image=is_image,
            safe_user_id=safe_user_id,
            safe_category=safe_category,
            username=username,
            title=title,
            progress_cb=tg_cb,
            stage_cb=stage_cb,
        )
        _update_job(
            job_id,
            status="done",
            stage="done",
            progress=100,
            message="Uploaded successfully!",
            reel=res.get("reel"),
        )
    except HTTPException as he:
        _update_job(job_id, status="error", stage="error", progress=100, error=str(he.detail), message=str(he.detail))
    except Exception as exc:
        err_msg = f"Upload failed: {str(exc)[:250]}"
        _update_job(job_id, status="error", stage="error", progress=100, error=err_msg, message=err_msg)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


# ==================== ROUTES ====================
@app.get("/")
@app.get("/health")
def health_check():
    return {
        "status": "ok",
        "service": "reelgram-backend",
        "version": "3.4.0-universal-embed",
        "mtproto_enabled": MTPROTO_ENABLED,
        "cryptg_enabled": CRYPTG_ENABLED,
        "mtproto_workers": MTPROTO_WORKERS,
        "upload_limit_mb": TG_UPLOAD_LIMIT_BYTES // (1024 * 1024),
        "stream_cache_max_mb": STREAM_CACHE_MAX_BYTES // (1024 * 1024),
        "ffmpeg": bool(shutil.which("ffmpeg")),
        "ffprobe": bool(shutil.which("ffprobe")),
        "adult_channel_configured": bool(TELEGRAM_ADULT_CHANNEL_ID),
    }


@app.post("/api/reels/process")
def process_reel(payload: ProcessReelRequest):
    url = (payload.url or "").strip()
    if not url or not re.match(r"^https?://", url, re.I):
        raise HTTPException(status_code=400, detail="Valid http/https URL bhejein.")

    user_id = (payload.user_id or "default-user").strip() or "default-user"
    platform = detect_platform(url)
    cleaned_cat = clean_category(payload.category)
    category = cleaned_cat if (platform != "pornhub" or is_adult_category(cleaned_cat)) else ADULT_CATEGORY
    target_channel = resolve_telegram_channel_id(category, platform=platform, source_url=url)

    dup = find_existing_duplicate(url, user_id)
    if dup:
        raise HTTPException(
            status_code=409,
            detail={"message": f"Already saved in {dup.get('category') or 'General'}."},
        )

    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            cookies_path = write_platform_cookies(platform, tmpdir)

            try:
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

                _log(f"Downloading ({platform}): {url}")
                video_path, info = download_video_with_ytdlp(
                    url, tmpdir, platform=platform, cookies_path=cookies_path
                )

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
                raise HTTPException(status_code=400, detail=f"Download failed: {strip_ansi(ytdlp_err)[:350]}")

            _log("Optimizing video for faststart...")
            video_path = optimize_video_for_fast_stream(video_path, tmpdir)

            thumb_jpg = os.path.join(tmpdir, "thumb.jpg")
            local_thumb: Optional[str] = None
            thumb_headers = (
                {"User-Agent": BROWSER_UA, "Referer": "https://www.pornhub.com/"}
                if platform == "pornhub"
                else None
            )
            if extract_video_thumbnail_ffmpeg(video_path, thumb_jpg):
                local_thumb = thumb_jpg
            elif info.get("thumbnail"):
                local_thumb = download_remote_thumbnail(
                    str(info["thumbnail"]), tmpdir, headers=thumb_headers
                )

            username = pick_best_username(info, url, platform)
            raw_title_text = (payload.title or info.get("title") or info.get("description") or "").strip()
            raw_title = raw_title_text.splitlines()[0] if raw_title_text else ""
            final_title = clean_caption(raw_title, username, fallback=f"{platform.title()} Video")

            base_caption = f"{username} | {category} | {final_title}"
            tg_caption = format_telegram_caption(base_caption, url)
            try:
                tg_file_id, msg_id = upload_file_to_telegram(
                    video_path,
                    caption=tg_caption,
                    is_image=False,
                    channel_id=target_channel,
                    thumb_path=local_thumb,
                )
            except HTTPException:
                raise
            except Exception as tg_err:
                raise HTTPException(status_code=502, detail=f"Telegram upload error: {tg_err}")

            tg_link = build_tg_channel_link(target_channel, message_id=msg_id)
            thumb_url = ""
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
                "tg_message_link": tg_link,
                "thumbnail_url": thumb_url,
                "video_url": "",
                "media_type": "video",
            }
            inserted = safe_insert_user_reel(row)
            saved = attach_telegram_links(inserted, target_channel, message_id=msg_id)
            _log(f"Saved reel #{saved.get('id')} ({category})")
            return {"status": "ok", "media_type": "video", "reel": saved}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Process failed: {str(exc)[:250]}")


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

    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, f"upload_{uuid.uuid4().hex}{ext}")
            total_bytes = 0
            with open(local_path, "wb") as out:
                while True:
                    chunk = await file.read(1024 * 1024)
                    if not chunk:
                        break
                    total_bytes += len(chunk)
                    if total_bytes > TG_UPLOAD_LIMIT_BYTES:
                        lim_mb = TG_UPLOAD_LIMIT_BYTES // (1024 * 1024)
                        raise HTTPException(
                            status_code=413,
                            detail=f"File {lim_mb} MB Telegram limit se badi hai.",
                        )
                    out.write(chunk)

            if total_bytes == 0:
                raise HTTPException(status_code=400, detail="Empty file received.")

            return await run_in_threadpool(
                _finalize_uploaded_file,
                local_path,
                tmpdir,
                file.filename or "",
                file.content_type,
                is_image,
                safe_user_id,
                safe_category,
                username,
                title,
            )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Upload failed: {str(exc)[:250]}")


@app.post("/api/reels/process-async")
def process_reel_async(payload: ProcessReelRequest):
    url = (payload.url or "").strip()
    if not url or not re.match(r"^https?://", url, re.I):
        raise HTTPException(status_code=400, detail="Valid http/https URL bhejein.")

    user_id = (payload.user_id or "default-user").strip() or "default-user"
    platform = detect_platform(url)
    cleaned_cat = clean_category(payload.category)
    category = cleaned_cat if (platform != "pornhub" or is_adult_category(cleaned_cat)) else ADULT_CATEGORY
    dedup_key = f"{user_id}:{extract_media_key(url) or normalize_url_comparable(url)}"

    existing_job = _find_active_job_by_key(dedup_key)
    if existing_job:
        out = dict(existing_job)
        out.pop("dedup_key", None)
        return {"status": "ok", "job_id": out["job_id"], "job": out, "reused": True}

    dup = find_existing_duplicate(url, user_id)
    if dup:
        raise HTTPException(
            status_code=409,
            detail={"message": f"Already saved in {dup.get('category') or 'General'}."},
        )

    job = _create_job(kind="link", label=payload.title or url, category=category, dedup_key=dedup_key)
    t = threading.Thread(
        target=_run_process_reel_job,
        args=(job["job_id"], url, user_id, category, payload.title),
        daemon=True,
    )
    t.start()
    out = dict(job)
    out.pop("dedup_key", None)
    return {"status": "ok", "job_id": out["job_id"], "job": out}


@app.post("/api/reels/upload-async")
async def upload_reel_file_async(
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

    tmpdir = tempfile.mkdtemp(prefix="reelgram_up_")
    try:
        local_path = os.path.join(tmpdir, f"upload_{uuid.uuid4().hex}{ext}")
        total_bytes = 0
        with open(local_path, "wb") as out:
            while True:
                chunk = await file.read(1024 * 1024)
                if not chunk:
                    break
                total_bytes += len(chunk)
                if total_bytes > TG_UPLOAD_LIMIT_BYTES:
                    lim_mb = TG_UPLOAD_LIMIT_BYTES // (1024 * 1024)
                    raise HTTPException(
                        status_code=413,
                        detail=f"File {lim_mb} MB Telegram limit se badi hai.",
                    )
                out.write(chunk)

        if total_bytes == 0:
            raise HTTPException(status_code=400, detail="Empty file received.")

        job = _create_job(kind="upload", label=title or file.filename or "Upload", category=safe_category)
        t = threading.Thread(
            target=_run_upload_file_job,
            args=(
                job["job_id"],
                local_path,
                tmpdir,
                file.filename or "",
                file.content_type,
                is_image,
                safe_user_id,
                safe_category,
                username,
                title,
            ),
            daemon=True,
        )
        t.start()
        out = dict(job)
        out.pop("dedup_key", None)
        return {"status": "ok", "job_id": out["job_id"], "job": out}
    except Exception:
        shutil.rmtree(tmpdir, ignore_errors=True)
        raise


@app.get("/api/reels/jobs")
def list_reel_jobs(limit: int = Query(default=15, ge=1, le=50)):
    return {"status": "ok", "jobs": _list_jobs(limit=limit)}


@app.get("/api/reels/jobs/{job_id}")
def get_reel_job(job_id: str):
    job = _get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found or expired.")
    return {"status": "ok", "job": job}


@app.post("/api/reels/fix-usernames")
def fix_numeric_usernames(limit: int = Query(default=20, ge=1, le=100)):
    res = supabase.table("user_reels").select("id, source_url, ig_username").order("created_at", desc=True).execute()
    numeric_rows = [
        r for r in (res.data or [])
        if is_numeric_handle(r.get("ig_username")) and (r.get("source_url") or "").startswith("http")
    ][:limit]

    updated: List[Dict[str, str]] = []
    failed: List[Dict[str, str]] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        cookie_cache: Dict[str, Optional[str]] = {}

        for row in numeric_rows:
            reel_id = row["id"]
            src_url = row["source_url"]
            old_name = row.get("ig_username") or ""
            platform = detect_platform(src_url)
            new_name = ""

            if platform == "tiktok":
                m = re.search(r"tiktok\.com/@([^/?#]+)", src_url, re.I)
                if m and not is_numeric_handle(m.group(1)):
                    new_name = clean_username(m.group(1))

            if not new_name:
                if platform not in cookie_cache:
                    cookie_cache[platform] = write_platform_cookies(platform, tmpdir)
                ydl_opts: Dict[str, Any] = {
                    "quiet": True,
                    "no_warnings": True,
                    "skip_download": True,
                    "noplaylist": True,
                    "socket_timeout": 20,
                }
                if platform == "pornhub":
                    ydl_opts["http_headers"] = {
                        "User-Agent": BROWSER_UA,
                        "Referer": "https://www.pornhub.com/",
                    }
                if cookie_cache[platform]:
                    ydl_opts["cookiefile"] = cookie_cache[platform]
                try:
                    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                        info = ydl.extract_info(src_url, download=False) or {}
                    if "entries" in info and info["entries"]:
                        info = next((e for e in info["entries"] if e), info)
                    candidate = pick_best_username(info, src_url, platform)
                    if candidate and candidate.lower() != f"@{platform}" and not is_numeric_handle(candidate):
                        new_name = candidate
                except Exception as exc:
                    failed.append({"id": str(reel_id), "error": str(exc)[:140]})
                    continue

            if new_name:
                supabase.table("user_reels").update({"ig_username": new_name}).eq("id", reel_id).execute()
                updated.append({"id": str(reel_id), "old": old_name, "new": new_name})
            else:
                failed.append({"id": str(reel_id), "error": "Username not found"})

    return {
        "status": "ok",
        "checked": len(numeric_rows),
        "updated_count": len(updated),
        "updated": updated,
        "failed": failed,
    }


@app.get("/api/reels/{reel_id}/telegram-link")
def get_reel_telegram_link(reel_id: str):
    row = get_reel_row_cached(reel_id)
    if not row:
        raise HTTPException(status_code=404, detail="Reel not found.")
    tg_file_id = (row.get("tg_file_id") or "").strip()
    if not tg_file_id:
        raise HTTPException(status_code=404, detail="Telegram file_id missing.")

    target_channel = resolve_telegram_channel_id(
        str(row.get("category") or ""),
        source_url=str(row.get("source_url") or ""),
    )
    parsed_mt = parse_mtproto_file_id(tg_file_id)
    if parsed_mt:
        mt_ch, mt_msg_id = parsed_mt
        return {
            "status": "ok",
            "id": reel_id,
            "source_url": row.get("source_url") or "",
            "tg_file_id": tg_file_id,
            "telegram_file_url": "",
            "telegram_file_path": "",
            "telegram_stream_url": f"/api/reels/{reel_id}/stream",
            "stream_url": build_stream_link(reel_id),
            "tg_channel_link": build_tg_channel_link(mt_ch, message_id=mt_msg_id),
            "warning": "",
        }

    file_url = ""
    file_path = ""
    warning = ""
    try:
        file_url, file_path = get_telegram_file_url(tg_file_id, force_refresh=True)
    except HTTPException as exc:
        warning = str(exc.detail)
    return {
        "status": "ok",
        "id": reel_id,
        "source_url": row.get("source_url") or "",
        "tg_file_id": tg_file_id,
        "telegram_file_url": file_url,
        "telegram_file_path": file_path,
        "telegram_stream_url": f"/api/reels/{reel_id}/stream",
        "stream_url": build_stream_link(reel_id),
        "tg_channel_link": build_tg_channel_link(target_channel),
        "warning": warning,
    }


def _fetch_legacy_head(tg_file_id: str, row: Dict[str, Any]) -> Optional[Tuple[bytes, int, str]]:
    now = time.time()
    with _cache_lock:
        cached = _legacy_head_cache.get(tg_file_id)
        if cached and cached[3] > now:
            _legacy_head_cache.move_to_end(tg_file_id)
            return cached[0], cached[1], cached[2]

    tg_session = get_tg_session()
    tg_url, tg_path = get_telegram_file_url(tg_file_id, force_refresh=False)
    resp = tg_session.get(
        tg_url,
        headers={"Range": f"bytes=0-{LEGACY_HEAD_BYTES - 1}"},
        timeout=30,
    )
    if resp.status_code in (401, 403, 404):
        tg_url, tg_path = get_telegram_file_url(tg_file_id, force_refresh=True)
        resp = tg_session.get(
            tg_url,
            headers={"Range": f"bytes=0-{LEGACY_HEAD_BYTES - 1}"},
            timeout=30,
        )
    if resp.status_code not in (200, 206) or not resp.content:
        return None

    total_size = 0
    cr = resp.headers.get("Content-Range") or ""
    m = re.search(r"/(\d+)$", cr)
    if m:
        total_size = int(m.group(1))
    elif resp.status_code == 200:
        total_size = len(resp.content)
    if total_size <= 0:
        return None

    ctype = detect_content_type(tg_path, row)
    head_bytes = resp.content
    with _cache_lock:
        _legacy_head_cache[tg_file_id] = (head_bytes, total_size, ctype, now + TG_FILE_CACHE_TTL)
        _legacy_head_cache.move_to_end(tg_file_id)
        while len(_legacy_head_cache) > LEGACY_HEAD_MAX:
            _legacy_head_cache.popitem(last=False)
    return head_bytes, total_size, ctype


def _open_legacy_bot_stream(tg_file_id: str, req_headers: Dict[str, str]):
    tg_session = get_tg_session()
    tg_url, tg_path = get_telegram_file_url(tg_file_id, force_refresh=False)
    upstream = tg_session.get(tg_url, headers=req_headers, stream=True, timeout=60)
    if upstream.status_code in (401, 403, 404):
        upstream.close()
        tg_url, tg_path = get_telegram_file_url(tg_file_id, force_refresh=True)
        upstream = tg_session.get(tg_url, headers=req_headers, stream=True, timeout=60)
    return upstream, tg_path


@app.api_route("/api/reels/{reel_id}/stream", methods=["GET", "HEAD"])
async def stream_reel(reel_id: str, request: Request):
    row = await run_in_threadpool(get_reel_row_cached, reel_id)
    if not row:
        raise HTTPException(status_code=404, detail="Reel not found.")

    tg_file_id = (row.get("tg_file_id") or "").strip()
    if not tg_file_id:
        fallback_url = (row.get("video_url") or row.get("thumbnail_url") or "").strip()
        if fallback_url.startswith("http"):
            return RedirectResponse(url=fallback_url)
        raise HTTPException(status_code=404, detail="Media file not found.")

    # 1) New 2 GB MTProto media (4-worker parallel + RAM block cache + local disk cache)
    parsed_mt = parse_mtproto_file_id(tg_file_id)
    if parsed_mt:
        if not MTPROTO_ENABLED:
            raise HTTPException(status_code=500, detail="MTProto credentials missing on server.")
        mt_ch, mt_msg_id = parsed_mt
        return await stream_mtproto_media(mt_ch, mt_msg_id, row, request)

    # 2) Legacy Bot API media (with iPhone RAM head cache + MTProto fallback for >20 MB files)
    range_header = request.headers.get("range")
    if range_header and request.method == "GET":
        m_small = re.match(r"bytes=(\d+)-(\d+)$", range_header.strip(), re.I)
        if m_small and int(m_small.group(2)) < LEGACY_HEAD_BYTES:
            try:
                head_res = await run_in_threadpool(_fetch_legacy_head, tg_file_id, row)
            except HTTPException as exc:
                if exc.status_code == 413 and MTPROTO_ENABLED:
                    msg_link = await run_in_threadpool(fetch_reel_tg_message_link, reel_id)
                    parsed_link = parse_tg_message_link(msg_link)
                    if parsed_link:
                        return await stream_mtproto_media(parsed_link[0], parsed_link[1], row, request)
                head_res = None
            if head_res is not None:
                head_bytes, total_size, ctype = head_res
                s_idx = int(m_small.group(1))
                e_idx = min(int(m_small.group(2)), total_size - 1)
                if s_idx <= e_idx < len(head_bytes):
                    part = head_bytes[s_idx : e_idx + 1]
                    return Response(
                        content=part,
                        status_code=206,
                        media_type=ctype,
                        headers={
                            "Accept-Ranges": "bytes",
                            "Content-Range": f"bytes {s_idx}-{e_idx}/{total_size}",
                            "Content-Length": str(len(part)),
                            "ETag": f'"legacy-{reel_id}-{total_size}"',
                            "Cache-Control": "public, max-age=86400",
                            "X-Accel-Buffering": "no",
                        },
                    )

    req_headers = {"Range": range_header} if range_header else {}
    try:
        upstream, tg_path = await run_in_threadpool(
            _open_legacy_bot_stream, tg_file_id, req_headers
        )
    except HTTPException as exc:
        if exc.status_code == 413 and MTPROTO_ENABLED:
            msg_link = await run_in_threadpool(fetch_reel_tg_message_link, reel_id)
            parsed_link = parse_tg_message_link(msg_link)
            if parsed_link:
                return await stream_mtproto_media(parsed_link[0], parsed_link[1], row, request)
        raise

    if upstream.status_code not in (200, 206):
        status = upstream.status_code
        upstream.close()
        raise HTTPException(status_code=502, detail=f"Telegram stream error ({status})")

    content_type = detect_content_type(tg_path, row)
    resp_headers = {
        "Accept-Ranges": "bytes",
        "ETag": f'"legacy-{reel_id}"',
        "Cache-Control": "public, max-age=86400",
        "X-Accel-Buffering": "no",
    }
    for h in ("Content-Range", "Content-Length"):
        if h in upstream.headers:
            resp_headers[h] = upstream.headers[h]

    if request.method == "HEAD":
        upstream.close()
        return Response(
            status_code=upstream.status_code,
            media_type=content_type,
            headers=resp_headers,
        )

    def iter_bytes():
        try:
            for chunk in upstream.iter_content(chunk_size=1024 * 512):
                if chunk:
                    yield chunk
        except requests.RequestException:
            pass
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
    invalidate_reel_cache(reel_id)
    return {"status": "ok", "id": reel_id, "category": new_cat}


@app.delete("/api/reels/{reel_id}")
def delete_reel(reel_id: str, user_id: Optional[str] = Query(default=None)):
    existing = get_reel_row_cached(reel_id)
    res = supabase.table("user_reels").delete().eq("id", reel_id).execute()
    if not res.data:
        raise HTTPException(status_code=404, detail="Reel not found.")
    if existing and existing.get("tg_file_id"):
        _remove_disk_cache_for_file_id(str(existing["tg_file_id"]))
    invalidate_reel_cache(reel_id)
    return {"status": "ok", "deleted_id": reel_id}

# ==================== LOCAL WI-FI TURBO FRONTEND (/app/) ====================
LOCAL_FRONTEND_DIR = os.path.expanduser(
    (os.getenv("LOCAL_FRONTEND_DIR") or "~/reel-ott-frontend").strip()
)
if os.path.isdir(LOCAL_FRONTEND_DIR):
    @app.get("/app")
    def redirect_local_app():
        return RedirectResponse(url="/app/")

    app.mount("/app", StaticFiles(directory=LOCAL_FRONTEND_DIR, html=True), name="local-app")
