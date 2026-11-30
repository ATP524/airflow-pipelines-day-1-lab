"""Real local Iceberg and SQL logic checks; DuckDB is not Snowflake integration."""
import os
import tempfile
import unittest
from datetime import date, timedelta
from unittest.mock import patch

from dataexpert_day1.capture import capture, normalize, read_capture, source_payload
from dataexpert_day1.warehouse import publish

D1 = date(2026, 1, 1)
D2 = D1 + timedelta(days=1)
D3 = D2 + timedelta(days=1)


class CaptureTests(unittest.TestCase):
    def test_duplicate_and_conflict(self):
        payload = source_payload("fixture", D1)
        self.assertEqual([101, 102, 201], [row["lesson_id"] for row in normalize(payload)])
        payload["lessons"][-1]["title"] = "Different"
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            normalize(payload)
        with self.assertRaisesRegex(ValueError, "Empty"):
            normalize({"lessons": []})

    def test_iceberg_partitions_and_replay(self):
        def unexpected(*_):
            self.fail("A replay fetched from the source again")

        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, {"DAY1_ICEBERG_DIR": root}):
            self.assertEqual(capture("fixture", D1), 3)
            original = read_capture("fixture", D1)
            self.assertEqual(capture("fixture", D2), 3)
            self.assertEqual(capture("fixture", D1, source=unexpected), 3)
            self.assertEqual(read_capture("fixture", D1), original)
            self.assertEqual({101, 103, 301}, {r["lesson_id"] for r in read_capture("fixture", D2)})


class WarehouseTests(unittest.TestCase):
    def test_roll_forward_gap_rollback_and_old_replay(self):
        import duckdb

        def rows(day):
            return [dict(row, snapshot_date=day) for row in normalize(source_payload("fixture", day))]

        class LocalConnection:
            def __init__(self, db):
                self.db = db

            def cursor(self):
                # DuckDB .cursor() opens a separate connection. Use the same one
                # for assertions so all tests see the actual committed state.
                return self

            def execute(self, statement, parameters=()):
                self.db.execute(statement, parameters)

            def fetchone(self):
                return self.db.fetchone()

            def close(self):
                pass

        def state(db):
            return [db.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall()
                    for table in ("lesson_daily", "program_daily", "program_cumulative", "snapshot_days")]

        with duckdb.connect() as db:
            conn = LocalConnection(db)
            publish(conn, "fixture", D1, rows(D1))
            first = state(db)
            with self.assertRaisesRegex(ValueError, "Missing"):
                publish(conn, "fixture", D3, rows(D3))
            self.assertEqual(state(db), first)
            publish(conn, "fixture", D2, rows(D2))
            publish(conn, "fixture", D3, rows(D3))
            expected = state(db)
            self.assertEqual(db.execute(
                "SELECT program_id, lesson_count, added_lessons, removed_lessons "
                "FROM program_daily WHERE snapshot_date = ? ORDER BY program_id", [D2]
            ).fetchall(), [(10, 2, 1, 1), (20, 0, 0, 1), (30, 1, 1, 0)])
            self.assertEqual(db.execute(
                "SELECT program_id, lesson_count, first_seen, last_seen, days_present, lesson_days "
                "FROM program_cumulative WHERE snapshot_date = ? ORDER BY program_id", [D3]
            ).fetchall(), [(10, 1, D1, D3, 3, 5), (20, 2, D1, D3, 2, 3), (30, 0, D2, D2, 1, 1)])
            publish(conn, "fixture", D2, rows(D2))
            self.assertEqual(state(db), expected)
            with self.assertRaisesRegex(ValueError, "Lesson count or grain mismatch"):
                publish(conn, "fixture", D2, rows(D2) * 2)
            self.assertEqual(state(db), expected)
