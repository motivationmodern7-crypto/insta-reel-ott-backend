import os
import json
import uuid
import tempfile
import requests
import yt_dlp
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from google import genai
from supabase import create_client, Client

app = FastAPI(title="Instagram Reel OTT Backend")

# Frontend (Vercel/Local) se requests allow karne ke liye CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Environment Variables
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_SERVICE_KEY = os.environ.get("SUPABASE_SERVICE_KEY")
BUCKET_NAME = "reels-videos"

if not all([GEMINI_API_KEY, SUPABASE_URL, SUPABASE_SERVICE_KEY]):
    raise RuntimeError("Missing required environment variables: GEMINI_API_KEY, SUPABASE_URL, SUPABASE_SERVICE_KEY")

ai_client = genai.Client(api_key=GEMINI_API_KEY)
supabase: Client = create_client(SUPABASE_URL, SUPABASE_SERVICE_KEY)


class ReelCreateRequest(BaseModel):
    url: str
    user_id: str


def download_reel_video(reel_url: str, output_dir: str) -> dict:
    """yt-dlp se Instagram Reel download aur metadata extract karta hai."""
    unique_prefix = uuid.uuid4().hex
    out_template = os.path.join(output_dir, f"{unique_prefix}.%(ext)s")

    ydl_opts = {
        "format": "best[ext=mp4]/best",
        "outtmpl": out_template,
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
    }

    # Agar aapne cookies.txt repo mein rakhi ho toh automatically use hogi
    if os.path.exists("cookies.txt"):
        ydl_opts["cookiefile"] = "cookies.txt"

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(reel_url, download=True)
        downloaded_path = ydl.prepare_filename(info)

    # Agar extension mp4 nahi mila toh directory mein file dhoondhein
    if not os.path.exists(downloaded_path):
        for fname in os.listdir(output_dir):
            if fname.startswith(unique_prefix):
                downloaded_path = os.path.join(output_dir, fname)
                break

    if not os.path.exists(downloaded_path):
        raise RuntimeError("Video file download nahi ho payi.")

    caption = info.get("description") or info.get("title") or ""
    thumbnail_url = info.get("thumbnail") or ""

    return {
        "file_path": downloaded_path,
        "caption": caption,
        "thumbnail_url": thumbnail_url,
    }


def upload_to_supabase_storage(local_file_path: str, user_id: str) -> str:
    """Downloaded video ko Supabase Storage bucket mein upload karke public URL return karta hai."""
    file_name = f"{user_id}/{uuid.uuid4().hex}.mp4"

    with open(local_file_path, "rb") as f:
        file_bytes = f.read()

    supabase.storage.from_(BUCKET_NAME).upload(
        path=file_name,
        file=file_bytes,
        file_options={"content-type": "video/mp4", "upsert": "true"},
    )

    public_url = supabase.storage.from_(BUCKET_NAME).get_public_url(file_name)
    return public_url


def categorize_reel_with_ai(caption: str) -> dict:
    """Gemini se reel ke liye short title aur category nikalta hai."""
    prompt = f"""
    Analyze this Instagram Reel caption/text and return a valid JSON object with two keys:
    1. "title": A catchy 3 to 5 word title for this reel (in the same language as the caption or simple English).
    2. "category": Choose strictly ONE category from:
       ["Tech & AI", "Finance & Trading", "Comedy", "Education", "Fitness", "Motivation", "Lifestyle", "Entertainment", "Other"]

    If caption is empty, return title "Saved Reel" and category "Other".

    Caption:
    {caption}
    """

    response = ai_client.models.generate_content(
        model="gemini-2.5-flash",
        contents=prompt,
        config={"response_mime_type": "application/json"},
    )

    data = json.loads(response.text)
    return {
        "ai_title": str(data.get("title") or "Saved Reel").strip()[:100],
        "category": str(data.get("category") or "Other").strip(),
    }


@app.get("/")
def health_check():
    return {"status": "ok", "message": "Reel OTT Backend is running"}


@app.post("/api/reels/process")
async def process_reel(payload: ReelCreateRequest):
    if not payload.url.strip() or not payload.user_id.strip():
        raise HTTPException(status_code=400, detail="url aur user_id dono zaroori hain.")

    try:
        with tempfile.TemporaryDirectory() as tmp_dir:
            # 1. Video download & metadata extract
            extracted = download_reel_video(payload.url.strip(), tmp_dir)

            # 2. Permanent streaming link ke liye Supabase Storage mein upload
            permanent_video_url = upload_to_supabase_storage(
                extracted["file_path"], payload.user_id.strip()
            )

            # 3. AI se title aur category nikalna
            ai_meta = categorize_reel_with_ai(extracted["caption"])

            # 4. Supabase user_reels table mein record save karna
            new_row = {
                "user_id": payload.user_id.strip(),
                "video_url": permanent_video_url,
                "thumbnail_url": extracted["thumbnail_url"],
                "ai_title": ai_meta["ai_title"],
                "category": ai_meta["category"],
            }

            db_res = supabase.table("user_reels").insert(new_row).execute()
            saved_reel = db_res.data[0] if db_res.data else new_row

            return {"status": "success", "reel": saved_reel}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Processing failed: {str(e)}")