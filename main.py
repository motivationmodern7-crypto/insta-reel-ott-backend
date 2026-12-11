import re
from typing import Dict, List
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="REELFLIX Auto-Import 1 Reel API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Category ke hisaab se candidate Instagram Reel URLs + titles yahan rakhein
CURATED_CATEGORY_REELS: Dict[str, List[dict]] = {
    "bikini": [
        {"url": "https://www.instagram.com/reel/REPLACE_BIKINI_1/", "title": "Beachside Bikini Reel 1"},
        {"url": "https://www.instagram.com/reel/REPLACE_BIKINI_2/", "title": "Beachside Bikini Reel 2"},
        {"url": "https://www.instagram.com/reel/REPLACE_BIKINI_3/", "title": "Beachside Bikini Reel 3"},
    ],
    "saree": [
        {"url": "https://www.instagram.com/reel/REPLACE_SAREE_1/", "title": "Saree Look Reel 1"},
        {"url": "https://www.instagram.com/reel/REPLACE_SAREE_2/", "title": "Saree Look Reel 2"},
    ],
    "romance": [
        {"url": "https://www.instagram.com/reel/REPLACE_ROMANCE_1/", "title": "Romantic Reel 1"},
        {"url": "https://www.instagram.com/reel/REPLACE_ROMANCE_2/", "title": "Romantic Reel 2"},
    ],
    "general": [
        {"url": "https://www.instagram.com/reel/REPLACE_GENERAL_1/", "title": "Trending Reel 1"},
        {"url": "https://www.instagram.com/reel/REPLACE_GENERAL_2/", "title": "Trending Reel 2"},
    ],
}


class AutoImportOneRequest(BaseModel):
    category: str
    user_id: str
    existing_urls: List[str] = []


def normalize_url(raw_url: str) -> str:
    s = (raw_url or "").strip().lower()
    s = re.sub(r"^https?://(www\.)?", "", s)
    s = s.split("?")[0]
    return s.rstrip("/")


def extract_shortcode(raw_url: str) -> str:
    m = re.search(r"instagram\.com/(?:reel|reels|p|tv)/([A-Za-z0-9_-]+)", raw_url or "", re.IGNORECASE)
    return m.group(1).lower() if m else ""


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/api/reels/auto-import-one")
async def auto_import_one(req: AutoImportOneRequest):
    cat_key = (req.category or "General").strip().lower()

    seen_norm = set()
    seen_codes = set()
    for u in req.existing_urls or []:
        if not u:
            continue
        seen_norm.add(normalize_url(u))
        code = extract_shortcode(u)
        if code:
            seen_codes.add(code)

    candidates = list(CURATED_CATEGORY_REELS.get(cat_key) or [])
    if not candidates:
        for items in CURATED_CATEGORY_REELS.values():
            candidates.extend(items)

    for item in candidates:
        url = (item.get("url") or "").strip()
        if not url or "REPLACE_" in url:
            continue
        norm = normalize_url(url)
        code = extract_shortcode(url)
        if (norm and norm in seen_norm) or (code and code in seen_codes):
            continue

        return {
            "category": req.category,
            "reel": {
                "url": url,
                "title": item.get("title") or f"{req.category} Reel",
            },
        }

    raise HTTPException(
        status_code=404,
        detail=f'"{req.category}" ke liye koi nayi reel bachi nahi hai. Backend mein CURATED_CATEGORY_REELS mein naye links add karein.',
    )
