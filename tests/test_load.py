"""
tests/test_load.py
───────────────────
Unit tests for the load layer (news_pipeline/load_mongo.py).

Uses unittest.mock to simulate MongoDB — no real database needed.
"""

import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch, call

sys.path.insert(0, str(Path(__file__).parent.parent))
from news_pipeline.load_mongo import load_articles_to_mongo


# ── Sample fixture ────────────────────────────────────────────────────────────
SAMPLE_ARTICLES = [
    {
        "id": 1,
        "title": "AI Breakthrough Announced",
        "source": "TechCrunch",
        "url": "https://techcrunch.com/1",
        "published_at": "2025-05-17T06:00:00Z",
        "fetched_date": "2025-05-17",
    },
    {
        "id": 2,
        "title": "New Chip Design Doubles Performance",
        "source": "Wired",
        "url": "https://wired.com/2",
        "published_at": "2025-05-17T05:30:00Z",
        "fetched_date": "2025-05-17",
    },
]


class TestLoadArticlesToMongo(unittest.TestCase):

    def _make_mock_client(self):
        """Build a minimal MongoClient mock with collection.insert_many."""
        mock_client     = MagicMock()
        mock_db         = MagicMock()
        mock_collection = MagicMock()

        mock_client.__getitem__.return_value = mock_db
        mock_db.__getitem__.return_value     = mock_collection

        # insert_many returns an object with inserted_ids
        mock_result = MagicMock()
        mock_result.inserted_ids = ["id1", "id2"]
        mock_collection.insert_many.return_value = mock_result

        return mock_client, mock_collection

    def test_inserts_correct_number_of_documents(self):
        """insert_many must be called once with all documents."""
        mock_client, mock_collection = self._make_mock_client()

        result = load_articles_to_mongo(SAMPLE_ARTICLES, mock_client)

        mock_collection.insert_many.assert_called_once()
        args = mock_collection.insert_many.call_args[0][0]
        self.assertEqual(len(args), len(SAMPLE_ARTICLES))

    def test_returns_inserted_count(self):
        """Return value must equal the number of inserted documents."""
        mock_client, mock_collection = self._make_mock_client()

        result = load_articles_to_mongo(SAMPLE_ARTICLES, mock_client)
        self.assertEqual(result, 2)

    def test_returns_zero_for_empty_input(self):
        """Empty input must return 0 without calling insert_many."""
        mock_client, mock_collection = self._make_mock_client()

        result = load_articles_to_mongo([], mock_client)

        self.assertEqual(result, 0)
        mock_collection.insert_many.assert_not_called()

    def test_documents_passed_to_insert_many_unchanged(self):
        """Documents must be passed to insert_many without modification."""
        mock_client, mock_collection = self._make_mock_client()

        load_articles_to_mongo(SAMPLE_ARTICLES, mock_client)

        passed_docs = mock_collection.insert_many.call_args[0][0]
        self.assertEqual(passed_docs, SAMPLE_ARTICLES)

    def test_handles_insert_many_exception_gracefully(self):
        """If insert_many raises an unexpected exception, return 0 without crashing."""
        mock_client, mock_collection = self._make_mock_client()
        mock_collection.insert_many.side_effect = Exception("unexpected DB error")

        result = load_articles_to_mongo(SAMPLE_ARTICLES, mock_client)
        self.assertEqual(result, 0)

    def test_uses_correct_database_and_collection(self):
        """Must access the configured database and collection names."""
        from config.config import DB_NAME, COLLECTION_NAME

        mock_client     = MagicMock()
        mock_db         = MagicMock()
        mock_collection = MagicMock()

        mock_client.__getitem__.return_value = mock_db
        mock_db.__getitem__.return_value     = mock_collection

        mock_result = MagicMock()
        mock_result.inserted_ids = ["id1", "id2"]
        mock_collection.insert_many.return_value = mock_result

        load_articles_to_mongo(SAMPLE_ARTICLES, mock_client)

        mock_client.__getitem__.assert_called_with(DB_NAME)
        mock_db.__getitem__.assert_called_with(COLLECTION_NAME)


if __name__ == "__main__":
    unittest.main(verbosity=2)
