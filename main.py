import os
import re
import json
from typing import List, Optional
from urllib.parse import unquote, parse_qs, urlparse
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import httpx

app = FastAPI(title="REELFLIX Zero-Link Auto-Discovery API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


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


def build_category_queries(category: str) -> List[str]:
    cat = (category or "General").strip().lower()
    query_map = {
        "bikini": [
            'site:instagram.com/reel "bikini" model',
            'site:instagram.com/reel "swimwear" beach model',
        ],
        "saree": [
            'site:instagram.com/reel "saree" look',
            'site:instagram.com/reel "saree" ethnic fashion',
        ],
        "romance": [
            'site:instagram.com/reel "romance" couple love',
            'site:instagram.com/reel "romantic" reel',
        ],
    }
    return query_map.get(cat, [f'site:instagram.com/reel "{category}"'])


async def discover_instagram_reels_from_web(category: str, max_results: int = 25) -> List[dict]:
    """
    Bina kisi manual link ke public search index se real instagram.com/reel/... URLs discover karta hai.
    """
    queries = build_category_queries(category)
    discovered = []
    seen_codes = set()

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        )
    }

    async with httpx.AsyncClient(timeout=15.0, follow_redirects=True, headers=headers) as client:
        for q in queries:
            if len(discovered) >= max_results:
                break
            try:
                resp = await client.post("https://html.duckduckgo.com/html/", data={"q": q})
                if resp.status_code != 200:
                    continue
                html = resp.text

                # Extract result anchors & titles
                links = re.findall(
                    r'<a[^>]+class="result__a"[^>]+href="([^"]+)"[^>]*>(.*?)</a>',
                    html,
                    flags=re.IGNORECASE | re.DOTALL,
                )
                for raw_href, raw_title in links:
                    actual_url = raw_href
                    if "uddg=" in raw_href:
                        qs = parse_qs(urlparse(raw_href).query)
                        actual_url = unquote(qs.get("uddg", [raw_href])[0])

                    code_match = re.search(
                        r"https?://(?:www\.)?instagram\.com/(?:reel|reels)/([A-Za-z0-9_-]+)",
                        actual_url,
                        flags=re.IGNORECASE,
                    )
                    if not code_match:
                        continue

                    code = code_match.group(1)
                    if code.lower() in seen_codes:
                        continue
                    seen_codes.add(code.lower())

                    clean_title = re.sub(r"<[^>]+>", "", raw_title).strip()
                    clean_title = re.sub(r"\s+", " ", clean_title)
                    clean_url = f"https://www.instagram.com/reel/{code}/"

                    discovered.append(
                        {
                            "url": clean_url,
                            "title": clean_title[:120],
                            "caption": clean_title,
                            "creator": "",
                        }
                    )
                    if len(discovered) >= max_results:
                        break
            except Exception:
                continue

    return discovered


def keyword_category_score(category: str, item: dict) -> float:
    text = f"{item.get('title', '')} {item.get('caption', '')} {item.get('creator', '')}".lower()
    cat = (category or "").strip().lower()

    presets = {
        "bikini": ["bikini", "swimwear", "beach", "pool", "resort", "model"],
        "saree": ["saree", "sari", "ethnic", "traditional", "drape", "silk", "bridal"],
        "romance": ["romance", "romantic", "couple", "love", "date", "aesthetic"],
        "general": ["reel", "trending", "viral", "style", "look", "fashion"],
    }

    keywords = presets.get(cat, [cat])
    hits = sum(1 for kw in keywords if kw in text)
    return min(1.0, round(0.35 + hits * 0.2, 2))


async def ai_score_candidates(category: str, candidates: List[dict]) -> List[dict]:
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key or not candidates:
        for c in candidates:
            c["score"] = keyword_category_score(category, c)
        return candidates

    prompt = (
        f"Target category: '{category}'.\n"
        "Score each discovered Instagram reel candidate from 0.0 to 1.0 on how accurately "
        "it matches the target category based on its title/caption. Return ONLY a JSON array of numbers "
        "in the exact same order, e.g. [0.9, 0.2, 0.85].\n\n"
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
async def auto_import_zero_link(req: AutoImportPoolRequest):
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

    # Agar user ne manual pool diya hai toh use lein, warna live web discovery chalayein
    if req.pool and len(req.pool) > 0:
        raw_candidates = [item.model_dump() for item in req.pool]
    else:
        raw_candidates = await discover_instagram_reels_from_web(req.category, max_results=30)

    if not raw_candidates:
        raise HTTPException(
            status_code=502,
            detail="Live search se abhi koi public reel link nahi mil paya (rate-limit). Thodi der baad try karein.",
        )

    unseen = []
    skipped_duplicates = []
    for item in raw_candidates:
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
