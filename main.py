import os
import re
import json
from typing import List, Optional
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import httpx

app = FastAPI(title="REELFLIX Auto-Import Pool API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Default discovery pool (aap UI ke "Pool" modal se ya yahan directly entries add kar sakte hain)
DEFAULT_REEL_POOL = [
    {
        "url": "https://www.instagram.com/reel/SAMPLE_BIKINI_1/",
        "title": "Beachside Bikini Lookbook",
        "caption": "bikini swimwear beach resort summer model",
        "creator": "@beach_vibes",
    },
    {
        "url": "https://www.instagram.com/reel/SAMPLE_SAREE_1/",
        "title": "Traditional Banarasi Saree Drape",
        "caption": "saree sari ethnic bridal traditional look",
        "creator": "@ethnic_muse",
    },
]


class PoolReelItem(BaseModel):
    url: str
    title: Optional[str] = ""
    caption: Optional[str] = ""
    creator: Optional[str] = ""


class AutoImportPoolRequest(BaseModel):
    category: str
    user_id: str
    count: int = 10
    existing_urls: List[str] = []
    pool: Optional[List[PoolReelItem]] = None


def normalize_url(raw_url: str) -> str:
    s = (raw_url or "").strip().lower()
    s = re.sub(r"^https?://(www\.)?", "", s)
    s = s.split("?")[0]
    return s.rstrip("/")


def extract_shortcode(raw_url: str) -> str:
    m = re.search(r"instagram\.com/(?:reel|reels|p|tv)/([A-Za-z0-9_-]+)", raw_url or "", re.IGNORECASE)
    return m.group(1).lower() if m else ""


def keyword_category_score(category: str, item: dict) -> float:
    text = f"{item.get('title', '')} {item.get('caption', '')} {item.get('creator', '')} {item.get('url', '')}".lower()
    cat = (category or "").strip().lower()

    presets = {
        "bikini": ["bikini", "swimwear", "beach", "pool", "resort", "sunbathing", "model"],
        "saree": ["saree", "sari", "ethnic", "traditional", "drape", "silk", "bridal", "lehenga"],
        "romance": ["romance", "romantic", "couple", "love", "date", "aesthetic", "mood"],
        "general": ["reel", "trending", "viral", "style", "look", "fashion", "lifestyle"],
    }

    keywords = presets.get(cat, [cat])
    hits = sum(1 for kw in keywords if kw in text)
    return min(1.0, round(0.2 + hits * 0.25, 2))


async def ai_score_candidates(category: str, candidates: List[dict]) -> List[dict]:
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key or not candidates:
        for c in candidates:
            c["score"] = keyword_category_score(category, c)
        return candidates

    prompt = (
        f"Target category: '{category}'.\n"
        "Score each reel candidate from 0.0 to 1.0 on how accurately it matches the target category "
        "based on its title, caption, creator, and URL. Return ONLY valid JSON array of numbers "
        "in the exact same order, e.g. [0.9, 0.1, 0.75].\n\n"
        f"Candidates: {json.dumps(candidates, ensure_ascii=False)}"
    )

    try:
        endpoint = (
            "https://generativelanguage.googleapis.com/v1beta/models/"
            f"gemini-2.5-flash:generateContent?key={api_key}"
        )
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(
                endpoint,
                json={
                    "contents": [{"parts": [{"text": prompt}]}],
                    "generationConfig": {"temperature": 0.1},
                },
            )
            resp.raise_for_status()
            data = resp.json()
            raw_text = (
                data.get("candidates", [{}])[0]
                .get("content", {})
                .get("parts", [{}])[0]
                .get("text", "")
                .strip()
            )
            cleaned = raw_text.replace("```json", "").replace("```", "").strip()
            scores = json.loads(cleaned)
            if isinstance(scores, list) and len(scores) == len(candidates):
                for idx, c in enumerate(candidates):
                    c["score"] = max(0.0, min(1.0, float(scores[idx])))
                return candidates
    except Exception:
        pass

    for c in candidates:
        c["score"] = keyword_category_score(category, c)
    return candidates


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/api/reels/auto-import-pool")
async def auto_import_from_pool(req: AutoImportPoolRequest):
    target_count = max(1, min(req.count, 10))

    seen_norm = set()
    seen_codes = set()
    for u in req.existing_urls or []:
        if not u:
            continue
        seen_norm.add(normalize_url(u))
        code = extract_shortcode(u)
        if code:
            seen_codes.add(code)

    raw_pool = (
        [item.model_dump() for item in req.pool]
        if req.pool is not None
        else DEFAULT_REEL_POOL
    )

    unseen = []
    skipped_duplicates = []

    for item in raw_pool:
        url = (item.get("url") or "").strip()
        if not url:
            continue
        norm = normalize_url(url)
        code = extract_shortcode(url)

        if (norm and norm in seen_norm) or (code and code in seen_codes):
            skipped_duplicates.append(url)
            continue

        if norm:
            seen_norm.add(norm)
        if code:
            seen_codes.add(code)
        unseen.append(item)

    scored = await ai_score_candidates(req.category, unseen)

    accurate_sorted = sorted(scored, key=lambda x: x.get("score", 0.0), reverse=True)
    selected = [x for x in accurate_sorted if x.get("score", 0.0) >= 0.45][:target_count]

    if len(selected) < target_count:
        selected_urls = {x["url"] for x in selected}
        for item in accurate_sorted:
            if item["url"] not in selected_urls:
                selected.append(item)
                selected_urls.add(item["url"])
            if len(selected) >= target_count:
                break

    return {
        "category": req.category,
        "requested": target_count,
        "selected_count": len(selected),
        "selected_reels": selected,
        "skipped_duplicates_count": len(skipped_duplicates),
    }
