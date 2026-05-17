"""
news_pipeline/transform.py
───────────────────────────
Transformation layer: cleans and validates raw NewsAPI articles.

Function:
    transform_articles(raw_articles) → list[dict]

Transformation steps applied to each article:
    1. Extract title — skip records with no valid string title
    2. Trim & normalize — strip whitespace, collapse multiple spaces
    3. Encode — remove non-UTF-8 characters
    4. Length validation — truncate titles > 255 characters
    5. Deduplication — skip titles already seen (case-insensitive)
    6. Schema definition — output only required fields in a clean dict
"""

import logging
import re
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from config.config import MAX_TITLE_LENGTH, LOG_FORMAT, LOG_LEVEL

logging.basicConfig(level=LOG_LEVEL, format=LOG_FORMAT)
logger = logging.getLogger(__name__)


def _clean_title(raw_title: str) -> str | None:
    """
    Apply all text cleaning steps to a raw title string.

    Returns the cleaned title, or None if the title should be skipped.
    """
    # Step 1: must be a non-empty string
    if not isinstance(raw_title, str) or not raw_title.strip():
        return None

    # Step 2: trim leading/trailing whitespace + collapse internal spaces
    title = raw_title.strip()
    title = re.sub(r"\s+", " ", title)

    # Step 3: UTF-8 encode → remove unencodable characters
    title = title.encode("utf-8", errors="ignore").decode("utf-8")

    # Step 4: skip if empty after encoding
    if not title:
        return None

    # Step 5: truncate to max length
    if len(title) > MAX_TITLE_LENGTH:
        logger.info(
            "Title truncated from %d → %d chars: '%s…'",
            len(title), MAX_TITLE_LENGTH, title[:60]
        )
        title = title[:MAX_TITLE_LENGTH]

    return title


def transform_articles(raw_articles: list[dict]) -> list[dict]:
    """
    Clean, validate, and normalise raw NewsAPI article records.

    Args:
        raw_articles: List of raw article dicts from the extraction layer.

    Returns:
        List of clean article dicts with a consistent schema:
            id            — sequential integer identifier
            title         — cleaned, normalised title string
            source        — article source name (or "Unknown")
            url           — article URL
            published_at  — original ISO publish timestamp from NewsAPI
            fetched_date  — today's date (when the pipeline ran)
    """
    if not raw_articles:
        logger.warning("transform_articles received an empty list.")
        return []

    cleaned:     list[dict] = []
    seen_titles: set[str]   = set()   # for case-insensitive deduplication
    skipped_null    = 0
    skipped_dup     = 0

    for article in raw_articles:
        raw_title = article.get("title")

        # --- Step 1-5: clean the title ---
        title = _clean_title(raw_title)
        if title is None:
            skipped_null += 1
            continue

        # --- Step 5: deduplication (case-insensitive) ---
        title_key = title.lower()
        if title_key in seen_titles:
            skipped_dup += 1
            logger.debug("Duplicate title skipped: '%s'", title[:80])
            continue
        seen_titles.add(title_key)

        # --- Step 6: build clean schema ---
        source_info = article.get("source") or {}
        source_name = (
            source_info.get("name")
            if isinstance(source_info, dict)
            else str(source_info)
        ) or "Unknown"

        article_record = {
            "id":           len(cleaned) + 1,
            "title":        title,
            "source":       source_name,
            "url":          article.get("url", ""),
            "published_at": article.get("publishedAt", ""),
            "fetched_date": date.today().isoformat(),
        }
        cleaned.append(article_record)

    logger.info(
        "Transformation complete: %d clean | %d null/invalid skipped | %d duplicates skipped",
        len(cleaned), skipped_null, skipped_dup
    )
    return cleaned
