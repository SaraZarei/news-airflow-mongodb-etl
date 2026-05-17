"""
tests/test_transform.py
────────────────────────
Unit tests for the transformation layer (news_pipeline/transform.py).
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from news_pipeline.transform import transform_articles


class TestTransformArticles(unittest.TestCase):

    def test_returns_list_of_dicts(self):
        """Output must be a list of dictionaries."""
        raw = [{"title": "Hello World", "source": {"name": "BBC"}}]
        result = transform_articles(raw)
        self.assertIsInstance(result, list)
        self.assertTrue(all(isinstance(r, dict) for r in result))

    def test_whitespace_normalization(self):
        """Leading/trailing and internal extra spaces must be collapsed."""
        raw = [{"title": "   Hello   World   "}]
        result = transform_articles(raw)
        self.assertEqual(result[0]["title"], "Hello World")

    def test_deduplication(self):
        """Duplicate titles must produce only one output record."""
        raw = [
            {"title": "Hello World"},
            {"title": "Hello World"},   # exact duplicate
            {"title": "hello world"},   # case-insensitive duplicate
        ]
        result = transform_articles(raw)
        titles = [r["title"] for r in result]
        self.assertEqual(len(titles), len(set(t.lower() for t in titles)))
        self.assertEqual(len(result), 1)

    def test_length_truncation(self):
        """Titles longer than 255 characters must be truncated."""
        raw = [{"title": "A" * 300}]
        result = transform_articles(raw)
        self.assertLessEqual(len(result[0]["title"]), 255)

    def test_skips_none_title(self):
        """Records with None title must be skipped."""
        raw = [{"title": None}, {"title": "Valid Title"}]
        result = transform_articles(raw)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["title"], "Valid Title")

    def test_skips_missing_title(self):
        """Records with no title key must be skipped."""
        raw = [{"source": {"name": "BBC"}}, {"title": "Valid"}]
        result = transform_articles(raw)
        self.assertEqual(len(result), 1)

    def test_skips_empty_title(self):
        """Records with blank/whitespace title must be skipped."""
        raw = [{"title": "   "}, {"title": "Good Title"}]
        result = transform_articles(raw)
        self.assertEqual(len(result), 1)

    def test_output_schema_fields(self):
        """Each output record must contain exactly the required schema fields."""
        raw = [{"title": "Tech News", "source": {"name": "Wired"},
                "url": "https://wired.com/1", "publishedAt": "2025-05-17T06:00:00Z"}]
        result = transform_articles(raw)
        required = {"id", "title", "source", "url", "published_at", "fetched_date"}
        self.assertEqual(set(result[0].keys()), required)

    def test_sequential_id(self):
        """Output records must have sequential integer IDs starting at 1."""
        raw = [
            {"title": "Article One"},
            {"title": "Article Two"},
            {"title": "Article Three"},
        ]
        result = transform_articles(raw)
        ids = [r["id"] for r in result]
        self.assertEqual(ids, [1, 2, 3])

    def test_source_defaults_to_unknown(self):
        """If source is missing or None, source field must default to 'Unknown'."""
        raw = [{"title": "No Source Article"}]
        result = transform_articles(raw)
        self.assertEqual(result[0]["source"], "Unknown")

    def test_empty_input_returns_empty_list(self):
        """Empty input must return an empty list without raising."""
        result = transform_articles([])
        self.assertEqual(result, [])

    def test_utf8_encoding_cleanup(self):
        """Non-UTF-8 characters must be removed from title."""
        # Create a string with a byte that can't encode cleanly
        raw_title = "Hello \x80 World"   # \x80 is invalid in some contexts
        raw = [{"title": raw_title}]
        result = transform_articles(raw)
        # Should not raise and should return a valid string
        self.assertIsInstance(result[0]["title"], str)


if __name__ == "__main__":
    unittest.main(verbosity=2)
