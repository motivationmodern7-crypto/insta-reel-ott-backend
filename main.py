import os
from typing import Optional
import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

app = FastAPI(title="REELFLIX Backend API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
SUPABASE_URL = os.getenv("SUPABASE_URL", "https://jushehtgpzxpyojlkzdl.supabase.co")
SUPABASE_SERVICE_KEY = os.getenv("SUPABASE_SERVICE_KEY") or os.getenv("SUPABASE_ANON_KEY", "")


class TelegramReelCreate(BaseModel):
    telegram_file_id: str
    user_id: str = "default-user"
    title: Optional[str] = None
    ig_username: Optional[str] = "@telegram_upload"
    category: str = "General"
    thumbnail_url: Optional[str] = None
    media_type: str = "long_video"


class CategoryPatchPayload(BaseModel):
    category: str
    user_id: str = "default-user"


def _sb_headers() -> dict:
    if not SUPABASE_SERVICE_KEY:
        raise HTTPException(status_code=500, detail="Supabase API key missing on server")
    return {
        "apikey": SUPABASE_SERVICE_KEY,
        "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "return=representation",
    }


@app.get("/")
async def root():
    return {"ok": True, "service": "REELFLIX Backend API"}


@app.get("/api/telegram/recent-videos")
async def get_recent_telegram_videos():
    if not TELEGRAM_BOT_TOKEN:
        raise HTTPException(status_code=500, detail="TELEGRAM_BOT_TOKEN set nahi hai")

    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.get(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates",
            params={
                "limit": 50,
                "allowed_updates": '["message","channel_post"]',
            },
        )
        data = resp.json()
        if not resp.is_success or not data.get("ok"):
            raise HTTPException(
                status_code=502,
                detail=f"Telegram getUpdates error: {data.get('description', 'failed')}",
            )

    videos = []
    seen_file_ids = set()

    for upd in reversed(data.get("result", [])):
        msg = upd.get("message") or upd.get("channel_post") or {}
        vid = msg.get("video") or msg.get("document")

        if not vid:
            continue

        file_id = vid.get("file_id")
        if not file_id or file_id in seen_file_ids:
            continue

        mime = vid.get("mime_type", "")
        if "video" not in vid and not str(mime).startswith("video/"):
            continue

        seen_file_ids.add(file_id)
        caption = (msg.get("caption") or vid.get("file_name") or "Telegram Video").strip()
        file_size = vid.get("file_size") or 0
        size_mb = round(file_size / (1024 * 1024), 1) if file_size else None

        videos.append({
            "file_id": file_id,
            "title": caption[:100],
            "duration": vid.get("duration"),
            "size_mb": size_mb,
            "chat_title": (msg.get("chat") or {}).get("title") or "Telegram",
        })

    return {"ok": True, "videos": videos}


@app.post("/api/reels/telegram")
async def add_telegram_video(payload: TelegramReelCreate):
    file_id = payload.telegram_file_id.strip()
    if not file_id:
        raise HTTPException(status_code=400, detail="telegram_file_id zaroori hai")

    if not TELEGRAM_BOT_TOKEN:
        raise HTTPException(status_code=500, detail="TELEGRAM_BOT_TOKEN set nahi hai")

    async with httpx.AsyncClient(timeout=30.0) as client:
        tg_resp = await client.get(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getFile",
            params={"file_id": file_id},
        )
        tg_data = tg_resp.json()
        if not tg_resp.is_success or not tg_data.get("ok"):
            raise HTTPException(
                status_code=400,
                detail=f"Invalid Telegram file_id: {tg_data.get('description', 'getFile failed')}",
            )

        record = {
            "user_id": payload.user_id,
            "ai_title": (payload.title or "").strip() or "Telegram Long Video",
            "ig_username": (payload.ig_username or "").strip() or "@telegram_upload",
            "category": (payload.category or "General").strip() or "General",
            "telegram_file_id": file_id,
            "source_url": None,
            "thumbnail_url": (payload.thumbnail_url or "").strip() or None,
            "media_type": payload.media_type or "long_video",
        }

        sb_resp = await client.post(
            f"{SUPABASE_URL}/rest/v1/user_reels",
            headers=_sb_headers(),
            json=record,
        )
        if not sb_resp.is_success:
            raise HTTPException(status_code=500, detail=f"Supabase insert error: {sb_resp.text}")

        return {"ok": True, "data": sb_resp.json()}


@app.patch("/api/reels/{reel_id}/category")
async def update_reel_category(reel_id: str, payload: CategoryPatchPayload):
    new_cat = (payload.category or "").strip()
    if not new_cat:
        raise HTTPException(status_code=400, detail="Category empty nahi ho sakti")

    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.patch(
            f"{SUPABASE_URL}/rest/v1/user_reels",
            headers=_sb_headers(),
            params={"id": f"eq.{reel_id}"},
            json={"category": new_cat},
        )
        if not resp.is_success:
            raise HTTPException(status_code=500, detail=f"Category update failed: {resp.text}")

        rows = resp.json()
        if not rows:
            raise HTTPException(status_code=404, detail="Reel nahi mili")

        return {"ok": True, "id": reel_id, "category": rows[0].get("category", new_cat), "data": rows}


@app.get("/api/reels/{reel_id}/stream")
async def stream_reel(reel_id: str, request: Request):
    if not TELEGRAM_BOT_TOKEN:
        raise HTTPException(status_code=500, detail="TELEGRAM_BOT_TOKEN set nahi hai")

    async with httpx.AsyncClient(timeout=60.0) as client:
        r_resp = await client.get(
            f"{SUPABASE_URL}/rest/v1/user_reels",
            headers=_sb_headers(),
            params={"id": f"eq.{reel_id}", "select": "*"},
        )
        rows = r_resp.json() if r_resp.is_success else []
        if not rows:
            raise HTTPException(status_code=404, detail="Video/Reel nahi mili")

        reel = rows[0]
        tg_file_id = (reel.get("telegram_file_id") or "").strip()

        if not tg_file_id:
            raise HTTPException(
                status_code=400,
                detail="Is item ke liye telegram_file_id nahi mila",
            )

        gf_resp = await client.get(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getFile",
            params={"file_id": tg_file_id},
        )
        gf_json = gf_resp.json()
        file_path = gf_json.get("result", {}).get("file_path")
        if not gf_resp.is_success or not gf_json.get("ok") or not file_path:
            raise HTTPException(status_code=502, detail="Telegram file_path fetch nahi ho saka")

        download_url = f"https://api.telegram.org/file/bot{TELEGRAM_BOT_TOKEN}/{file_path}"

        forward_headers = {}
        if "range" in request.headers:
            forward_headers["Range"] = request.headers["range"]

        upstream = await client.send(
            client.build_request("GET", download_url, headers=forward_headers),
            stream=True,
        )

        resp_headers = {
            "Accept-Ranges": "bytes",
            "Content-Type": upstream.headers.get("content-type", "video/mp4"),
        }
        if "content-range" in upstream.headers:
            resp_headers["Content-Range"] = upstream.headers["content-range"]
        if "content-length" in upstream.headers:
            resp_headers["Content-Length"] = upstream.headers["content-length"]

        async def iter_chunks():
            try:
                async for chunk in upstream.aiter_bytes(chunk_size=65536):
                    if chunk:
                        yield chunk
            finally:
                await upstream.aclose()

        return StreamingResponse(
            iter_chunks(),
            status_code=upstream.status_code,
            headers=resp_headers,
        )