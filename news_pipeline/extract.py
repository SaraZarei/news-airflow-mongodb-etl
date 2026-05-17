"""
news_pipeline/extract.py
─────────────────────────
Extraction layer: fetches technology news articles from the NewsAPI.

Function:
    fetch_news(api_key, keyword, page_size) → list[dict]

    - Queries /v2/everything with a rolling 24-hour UTC window
    - Returns raw article dicts with keys:
      source, author, title, description, url, urlToImage, publishedAt, content
    - Returns empty list on any failure (so Airflow task fails gracefully)
"""

import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).parent.parent))
from config.config import (
    NEWS_API_KEY, NEWS_API_URL, SEARCH_KEYWORD,
    PAGE_SIZE, LOG_FORMAT, LOG_LEVEL,
)

logging.basicConfig(level=LOG_LEVEL, format=LOG_FORMAT)
logger = logging.getLogger(__name__)


def fetch_news(
    api_key:    str = NEWS_API_KEY,
    keyword:    str = SEARCH_KEYWORD,
    page_size:  int = PAGE_SIZE,
) -> list[dict]:
    """
    Fetch the latest news articles from NewsAPI.

    Uses a rolling 24-hour UTC window so that every scheduled run
    fetches only fresh articles — not duplicates from previous runs.

    Args:
        api_key:   NewsAPI authentication key.
        keyword:   Search keyword (default: "technology").
        page_size: Max articles to return (default: 100, max: 100 on free tier).

    Returns:
        List of raw article dicts from the 'articles' field of the API response.
        Returns an empty list on any error.
    """
    if not api_key:
        logger.error("NEWS_API_KEY is not set. Cannot fetch news.")
        return []

    # Rolling 24-hour UTC window
    now  = datetime.now(tz=timezone.utc)
    from_dt = (now - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ")
    to_dt   = now.strftime("%Y-%m-%dT%H:%M:%SZ")

    params = {
        "q":       keyword,
        "from":    from_dt,
        "to":      to_dt,
        "sortBy":  "publishedAt",
        "pageSize": page_size,
        "apiKey":  api_key,
    }

    logger.info(
        "Fetching news from NewsAPI | keyword='%s' | window: %s → %s",
        keyword, from_dt, to_dt
    )

    try:
        response = requests.get(NEWS_API_URL, params=params, timeout=30)
        response.raise_for_status()
    except requests.exceptions.HTTPError as exc:
        logger.error("HTTP error from NewsAPI: %s", exc)
        return []
    except requests.exceptions.RequestException as exc:
        logger.error("Network error when calling NewsAPI: %s", exc)
        return []

    data     = response.json()
    status   = data.get("status")
    articles = data.get("articles", [])

    if status != "ok":
        logger.error("NewsAPI returned status '%s': %s", status, data.get("message"))
        return []

    logger.info("Fetched %d articles from NewsAPI.", len(articles))
    return articles


if __name__ == "__main__":
    articles = fetch_news()
    print(f"Fetched {len(articles)} articles.")
    for i, a in enumerate(articles[:5], 1):
        print(f"  {i}. {a.get('title', 'N/A')}")
