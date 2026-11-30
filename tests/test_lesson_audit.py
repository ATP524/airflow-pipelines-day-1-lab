import os
import unittest
from datetime import date, datetime, timezone
from unittest.mock import patch

from dataexpert_day1.capture import fetch_live, normalize, source_payload
from dataexpert_day1.lesson_audit import capture_summary, lesson_history

D1 = date(2026, 1, 1)
D2 = date(2026, 1, 2)
TARGET = '"lesson_snapshots"'


class CaptureTests(unittest.TestCase):
    def test_canonical_hash_and_conflicting_duplicates(self):
        first = {"lesson_id": 1, "program_id": 1, "title": "Test",
                 "content": {"items": ["a", "b"], "enabled": True}}
        reordered = {"content": {"enabled": True, "items": ["a", "b"]},
                     "title": "Test", "program_id": 1, "lesson_id": 1}
        self.assertEqual(len(normalize({"lessons": [first, reordered]})), 1)
        reordered["content"]["items"].reverse()
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            normalize({"lessons": [first, reordered]})
        with self.assertRaisesRegex(ValueError, "Empty"):
            normalize({"lessons": []})

    def test_live_source_auth_and_no_historical_fetch(self):
        with patch.dict(os.environ, {"DATAEXPERT_API_KEY": "mock-api-key"}), \
                patch("requests.get") as get, \
                patch("dataexpert_day1.capture.datetime") as clock:
            clock.now.return_value = datetime(2026, 1, 2, tzinfo=timezone.utc)
            response = get.return_value.__enter__.return_value
            response.status_code = 200
            response.json.return_value = {"lessons": []}
            with self.assertRaisesRegex(ValueError, "no historical snapshots"):
                source_payload(D1)
            get.assert_not_called()
            self.assertEqual(source_payload(D2), {"lessons": []})
            self.assertEqual(get.call_args.args, ("https://www.dataexpert.io/api/v1/lesson",))
            self.assertEqual(get.call_args.kwargs["headers"]["Authorization"], "Bearer mock-api-key")

    def test_missing_api_key_fails_before_request(self):
        with patch.dict(os.environ, {"DATAEXPERT_API_KEY": ""}), patch("requests.get") as get:
            with self.assertRaisesRegex(ValueError, "DATAEXPERT_API_KEY"):
                fetch_live()
            get.assert_not_called()


class GlueReaderTests(unittest.TestCase):
    def setUp(self):
        import duckdb

        self.conn = self.enterContext(duckdb.connect())
        self.conn.execute(f"""CREATE TABLE {TARGET} (
            snapshot_date DATE, lesson_id BIGINT, program_id BIGINT,
            title VARCHAR, content_sha256 VARCHAR
        )""")
        self.conn.executemany(f"INSERT INTO {TARGET} VALUES (?, ?, ?, ?, ?)", [
            (D1, 101, 10, "Scheduling", "old"),
            (D2, 101, 10, "Scheduling", "new"),
            (D2, 102, 10, "Retries", "another"),
        ])

    def test_summary_and_history_read_saved_snapshots(self):
        summary = capture_summary(self.conn, TARGET, D2)
        self.assertEqual((summary["lesson_count"], summary["program_count"]), (2, 1))
        self.assertEqual(summary["top_programs"], [{"program_id": 10, "lesson_count": 2}])
        history = lesson_history(self.conn, TARGET, D2, 101, 2)
        self.assertEqual([row["status"] for row in history["history"]], ["present", "changed"])

    def test_missing_day_is_not_an_empty_snapshot(self):
        with self.assertRaisesRegex(ValueError, "No Glue snapshot for 2025-12-31"):
            lesson_history(self.conn, TARGET, D2, 101, 3)
