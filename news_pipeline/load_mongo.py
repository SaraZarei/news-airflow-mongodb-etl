"""
news_pipeline/load_mongo.py
────────────────────────────
Load layer: inserts transformed articles into MongoDB.

Functions:
    get_mongo_client(mongo_url) → MongoClient
    load_articles_to_mongo(docs, client, db_name, collection_name) → int
"""

import logging
import sys
from pathlib import Path

from pymongo import MongoClient
from pymongo.errors import BulkWriteError, ConnectionFailure

sys.path.insert(0, str(Path(__file__).parent.parent))
from config.config import MONGO_URL, DB_NAME, COLLECTION_NAME, LOG_FORMAT, LOG_LEVEL

logging.basicConfig(level=LOG_LEVEL, format=LOG_FORMAT)
logger = logging.getLogger(__name__)


def get_mongo_client(mongo_url: str = MONGO_URL) -> MongoClient:
    """
    Create and verify a MongoDB client connection.

    Args:
        mongo_url: MongoDB connection URI.

    Returns:
        Connected MongoClient instance.

    Raises:
        ConnectionFailure if MongoDB is unreachable.
    """
    try:
        client = MongoClient(mongo_url, serverSelectionTimeoutMS=5000)
        client.admin.command("ping")
        logger.info("Connected to MongoDB at %s", mongo_url)
        return client
    except ConnectionFailure as exc:
        logger.error("Cannot connect to MongoDB: %s", exc)
        raise


def load_articles_to_mongo(
    docs:            list[dict],
    client:          MongoClient,
    db_name:         str = DB_NAME,
    collection_name: str = COLLECTION_NAME,
) -> int:
    """
    Insert a list of cleaned article documents into MongoDB.

    Uses insert_many() for efficiency. Each daily run inserts a new
    batch — articles are not deduplicated at the DB level here
    (deduplication already happened in the transform layer).

    Args:
        docs:            List of clean article dicts.
        client:          Active MongoClient instance.
        db_name:         Target database name.
        collection_name: Target collection name.

    Returns:
        Number of documents successfully inserted.
    """
    if not docs:
        logger.warning("No documents to insert into MongoDB.")
        return 0

    db         = client[db_name]
    collection = db[collection_name]

    try:
        result = collection.insert_many(docs, ordered=False)
        inserted = len(result.inserted_ids)
        logger.info(
            "Inserted %d documents into %s.%s",
            inserted, db_name, collection_name
        )
        return inserted

    except BulkWriteError as bwe:
        errors   = bwe.details.get("writeErrors", [])
        inserted = bwe.details.get("nInserted", 0)
        logger.error(
            "Bulk write error: %d inserted, %d error(s): %s",
            inserted, len(errors), errors[:3]
        )
        return inserted

    except Exception as exc:
        logger.error("Unexpected error during MongoDB insert: %s", exc)
        return 0
