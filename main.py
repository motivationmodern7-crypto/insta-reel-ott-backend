import os
import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

router = APIRouter()

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
SUPABASE_URL = os.getenv("SUPABASE_URL", "https://jushehtgpzxpyojlkzdl.supabase.co")
SUPABASE_SERVICE_KEY = os.getenv("SUPABASE_SERVICE_KEY", "")  # ya anon/service key jo backend use karta ho


class TelegramReelCreate(BaseModel):
    telegram_file_id: str
    user_id: str = "default-user"
    title: str | None = None
    ig_username: str | None = "@telegram_upload"
    category: str = "General"
    thumbnail_url: str | None = None
    media_type: str = "long_video"


@router.post("/api/reels/telegram")
async def add_telegram_video(payload: TelegramReelCreate):
    file_id = payload.telegram_file_id.strip()
    if not file_id:
        raise HTTPException(status_code=400, detail="telegram_file_id zaroori hai")

    if not TELEGRAM_BOT_TOKEN:
        raise HTTPException(status_code=500, detail="TELEGRAM_BOT_TOKEN set nahi hai")

    # Verify file_id with Telegram getFile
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
            "media_type": payload.media_type,
        }

        sb_headers = {
            "apikey": SUPABASE_SERVICE_KEY,
            "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
            "Content-Type": "application/json",
            "Prefer": "return=representation",
        }
        sb_resp = await client.post(
            f"{SUPABASE_URL}/rest/v1/user_reels",
            headers=sb_headers,
            json=record,
        )
        if not sb_resp.is_success:
            raise HTTPException(status_code=500, detail=f"Supabase insert error: {sb_resp.text}")

        inserted = sb_resp.json()
        return {"ok": True, "data": inserted}


@router.get("/api/reels/{reel_id}/stream")
async def stream_reel(reel_id: str, request: Request):
    if not SUPABASE_SERVICE_KEY or not TELEGRAM_BOT_TOKEN:
        raise HTTPException(status_code=500, detail="Server env keys missing")

    async with httpx.AsyncClient(timeout=60.0) as client:
        # Fetch reel row from Supabase
        sb_headers = {
            "apikey": SUPABASE_SERVICE_KEY,
            "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
        }
        r_resp = await client.get(
            f"{SUPABASE_URL}/rest/v1/user_reels",
            headers=sb_headers,
            params={"id": f"eq.{reel_id}", "select": "*"},
        )
        rows = r_resp.json() if r_resp.is_success else []
        if not rows:
            raise HTTPException(status_code=404, detail="Reel nahi mili")

        reel = rows[0]
        tg_file_id = (reel.get("telegram_file_id") or "").strip()

        if not tg_file_id:
            raise HTTPException(
                status_code=400,
                detail="Is item ke liye telegram_file_id nahi mila (apne existing reel stream logic se connect karein)",
            )

        # Get fresh Telegram file_path
        gf_resp = await client.get(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getFile",
            params={"file_id": tg_file_id},
        )
        gf_json = gf_resp.json()
        file_path = gf_json.get("result", {}).get("file_path")
        if not gf_resp.is_success or not gf_json.get("ok") or not file_path:
            raise HTTPException(status_code=502, detail="Telegram file_path fetch nahi ho saka")

        download_url = f"https://api.telegram.org/file/bot{TELEGRAM_BOT_TOKEN}/{file_path}"

        # Forward Range header if browser requests partial video chunks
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
