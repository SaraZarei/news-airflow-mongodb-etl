"""
config/config.py
─────────────────
Centralized configuration for the News ETL pipeline.
All settings come from environment variables — no hardcoded secrets.
"""

import os
from dotenv import load_dotenv

load_dotenv()

# ── NewsAPI ────────────────────────────────────────────────────────────────────
NEWS_API_KEY    = os.getenv("NEWS_API_KEY", "")
NEWS_API_URL    = "https://newsapi.org/v2/everything"
SEARCH_KEYWORD  = os.getenv("SEARCH_KEYWORD", "technology")
PAGE_SIZE       = int(os.getenv("PAGE_SIZE", "100"))

# ── MongoDB ───────────────────────────────────────────────────────────────────
MONGO_URL       = os.getenv("MONGO_URL", "mongodb://localhost:27017/")
DB_NAME         = os.getenv("DB_NAME",   "digital_tech_news")
COLLECTION_NAME = os.getenv("COLLECTION_NAME", "news")

# ── Article schema ────────────────────────────────────────────────────────────
MAX_TITLE_LENGTH = 255     # truncate titles longer than this

# ── Logging ───────────────────────────────────────────────────────────────────
LOG_FORMAT = "%(asctime)s  %(levelname)-8s  %(name)s  %(message)s"
LOG_LEVEL  = os.getenv("LOG_LEVEL", "INFO")
