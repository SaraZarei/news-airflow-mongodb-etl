"""
tests/test_fetch.py
────────────────────
Unit tests for the extraction layer (news_pipeline/extract.py).

Uses unittest.mock to avoid real API calls — tests run without
an internet connection or API key.
"""

import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).parent.parent))
from news_pipeline.extract import fetch_news


# ── Sample fixture ────────────────────────────────────────────────────────────
SAMPLE_API_RESPONSE = {
    "status": "ok",
    "totalResults": 3,
    "articles": [
        {
            "source": {"id": "techcrunch", "name": "TechCrunch"},
            "author": "Jane Doe",
            "title": "AI Breakthrough Announced",
            "description": "Researchers announce a major AI breakthrough.",
            "url": "https://techcrunch.com/article-1",
            "urlToImage": "https://techcrunch.com/img1.jpg",
            "publishedAt": "2025-05-17T06:00:00Z",
            "content": "Full article content here...",
        },
        {
            "source": {"id": "wired", "name": "Wired"},
            "author": "John Smith",
            "title": "New Chip Design Doubles Performance",
            "description": "A new chip architecture doubles compute speed.",
            "url": "https://wired.com/article-2",
            "urlToImage": "https://wired.com/img2.jpg",
            "publishedAt": "2025-05-17T05:30:00Z",
            "content": "Full article content here...",
        },
        {
            "source": {"id": None, "name": "Unknown Source"},
            "author": None,
            "title": "Tech Giant Acquires Startup",
            "description": None,
            "url": "https://example.com/article-3",
            "urlToImage": None,
            "publishedAt": "2025-05-17T05:00:00Z",
            "content": None,
        },
    ],
}


class TestFetchNews(unittest.TestCase):

    @patch("news_pipeline.extract.requests.get")
    def test_returns_list_of_dicts(self, mock_get):
        """fetch_news should return a list of dictionaries on success."""
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = SAMPLE_API_RESPONSE
        mock_resp.raise_for_status = MagicMock()
        mock_get.return_value = mock_resp

        result = fetch_news(api_key="fake_key")

        self.assertIsInstance(result, list)
        self.assertEqual(len(result), 3)
        self.assertIsInstance(result[0], dict)

    @patch("news_pipeline.extract.requests.get")
    def test_articles_have_required_keys(self, mock_get):
        """Each article should contain the expected NewsAPI fields."""
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = SAMPLE_API_RESPONSE
        mock_resp.raise_for_status = MagicMock()
        mock_get.return_value = mock_resp

        result = fetch_news(api_key="fake_key")
        required_keys = {"source", "author", "title", "url", "publishedAt"}

        for article in result:
            for key in required_keys:
                self.assertIn(key, article)

    @patch("news_pipeline.extract.requests.get")
    def test_returns_empty_list_on_api_error(self, mock_get):
        """fetch_news should return [] when API returns non-ok status."""
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"status": "error", "message": "apiKeyInvalid"}
        mock_resp.raise_for_status = MagicMock()
        mock_get.return_value = mock_resp

        result = fetch_news(api_key="bad_key")
        self.assertEqual(result, [])

    def test_returns_empty_list_when_no_api_key(self):
        """fetch_news should return [] immediately if api_key is empty."""
        result = fetch_news(api_key="")
        self.assertEqual(result, [])

    @patch("news_pipeline.extract.requests.get")
    def test_returns_empty_list_on_network_error(self, mock_get):
        """fetch_news should return [] on network/connection errors."""
        import requests as req_lib
        mock_get.side_effect = req_lib.exceptions.ConnectionError("no connection")

        result = fetch_news(api_key="fake_key")
        self.assertEqual(result, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
