import os
import re
from urllib.parse import urlparse
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from supabase import create_client
import google.generativeai as genai

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_ROLE_KEY"]  # ya sb_secret_...
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
if GEMINI_API_KEY:
    genai.configure(api_key=GEMINI_API_KEY)


class ReelRequest(BaseModel):
    url: str
    user_id: str
    title: str | None = None
    redirect_only: bool = True


def classify_with_gemini(url: str, custom_title: str | None) -> tuple[str, str]:
    parsed = urlparse(url)
    slug = re.sub(r"[-_/]+", " ", parsed.path).strip() or "TeraBox Video"
    fallback_title = custom_title.strip() if custom_title else slug[:60]

    if not GEMINI_API_KEY:
        return fallback_title, "TeraBox"

    try:
        model = genai.GenerativeModel("gemini-2.5-flash")
        prompt = (
            f"Given this video link: {url} and optional title: {custom_title or 'none'}, "
            "return ONLY two lines:\n"
            "TITLE: <short clean title up to 6 words>\n"
            "CATEGORY: <single category like Entertainment, Education, Tech, Motivation, Music, Gaming, Other>"
        )
        resp = model.generate_content(prompt)
        text = (resp.text or "").strip()
        title_match = re.search(r"TITLE:\s*(.+)", text, re.IGNORECASE)
        cat_match = re.search(r"CATEGORY:\s*(.+)", text, re.IGNORECASE)
        ai_title = custom_title.strip() if custom_title else (title_match.group(1).strip() if title_match else fallback_title)
        category = cat_match.group(1).strip() if cat_match else "TeraBox"
        return ai_title[:80], category[:40]
    except Exception:
        return fallback_title, "TeraBox"


@app.post("/api/reels/process")
def process_reel(payload: ReelRequest):
    url = payload.url.strip()
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Invalid URL")

    ai_title, category = classify_with_gemini(url, payload.title)

    row = {
        "user_id": payload.user_id,
        "source_url": url,
        "video_url": url,        # Stream click par seedha TeraBox redirect hoga
        "thumbnail_url": None,
        "ai_title": ai_title,
        "category": category,
    }

    try:
        res = supabase.table("user_reels").insert(row).execute()
        return {"status": "ok", "data": res.data}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Processing failed: {str(e)}")
