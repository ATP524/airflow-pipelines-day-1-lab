"""Exercise the audit SQL locally; Snowflake connectivity is not required."""
import unittest
from datetime import date
from functools import partial

from dataexpert_day1.lesson_audit_sql import day_over_day as audit_snapshots
from dataexpert_publish_analytics import LESSON_DAY_OVER_DAY_SQL

day_over_day = partial(audit_snapshots, sql=LESSON_DAY_OVER_DAY_SQL)

PREVIOUS = date(2026, 1, 1)
TODAY = date(2026, 1, 2)
TARGET = '"lesson_snapshots"'


class LessonAuditSQLTests(unittest.TestCase):
    def setUp(self):
        import duckdb

        self.conn = self.enterContext(duckdb.connect())
        self.conn.execute(f"""
            CREATE TABLE {TARGET} (
                "snapshot_date" DATE, "lesson_id" BIGINT, "content_sha256" VARCHAR
            )
        """)

    def insert(self, day, *lessons):
        self.conn.executemany(f"INSERT INTO {TARGET} VALUES (?, ?, ?)",
                              [(day, lesson_id, digest) for lesson_id, digest in lessons])

    def test_reports_every_category_and_before_after_hashes(self):
        self.insert(PREVIOUS, (1, "same"), (2, "before"), (3, "removed"))
        self.insert(TODAY, (1, "same"), (2, "after"), (4, "added"))
        result = day_over_day(self.conn, TARGET, TODAY)
        self.assertEqual(result["counts"], dict(added=1, removed=1, changed=1, unchanged=1))
        self.assertEqual(result["change_sample"], [
            dict(lesson_id=2, status="changed", previous_sha256="before", current_sha256="after"),
            dict(lesson_id=3, status="removed", previous_sha256="removed", current_sha256=None),
            dict(lesson_id=4, status="added", previous_sha256=None, current_sha256="added"),
        ])
        self.assertFalse(result["sample_truncated"])

    def test_sample_is_bounded_but_totals_are_not(self):
        self.insert(PREVIOUS, (1, "same"))
        self.insert(TODAY, *((lesson_id, "hash") for lesson_id in reversed(range(2, 32))),
                    (1, "same"))
        result = day_over_day(self.conn, TARGET, TODAY)
        self.assertEqual(result["counts"]["added"], 30)
        self.assertEqual([row["lesson_id"] for row in result["change_sample"]], list(range(2, 27)))
        self.assertTrue(result["sample_truncated"])

    def test_no_changes_still_returns_counts(self):
        for day in (PREVIOUS, TODAY):
            self.insert(day, (1, "same"))
        result = day_over_day(self.conn, TARGET, TODAY)
        self.assertEqual(result["counts"]["unchanged"], 1)
        self.assertEqual(result["change_sample"], [])

    def test_missing_previous_date_is_not_counted_as_additions(self):
        self.insert(TODAY, (1, "hash"))
        with self.assertRaisesRegex(ValueError, "No Glue snapshot for 2026-01-01"):
            day_over_day(self.conn, TARGET, TODAY)

    def test_duplicate_ids_and_missing_hashes_fail(self):
        self.insert(PREVIOUS, (1, "hash"))
        for lessons in (((1, "hash"), (1, "hash")), ((1, None),), ((1, " "),)):
            with self.subTest(lessons=lessons):
                self.conn.execute(f"DELETE FROM {TARGET} WHERE snapshot_date = ?", (TODAY,))
                self.insert(TODAY, *lessons)
                with self.assertRaisesRegex(ValueError, "Invalid Glue snapshot for 2026-01-02"):
                    day_over_day(self.conn, TARGET, TODAY)
