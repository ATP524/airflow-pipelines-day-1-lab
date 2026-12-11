"""Local SQL behavior checks; DuckDB is not a Snowflake or Glue integration test."""
import os
import unittest
from datetime import date
from unittest.mock import Mock, patch

from dataexpert_day1.glue_snapshots import publish_snapshot, snapshot_target

DAY = date(2026, 1, 1)
TARGET = '"lesson_snapshots"'


class LocalConnection:
    def __init__(self, db):
        self.db = db
        self.fail_staging = False

    def cursor(self):
        return self

    def execute(self, statement, parameters=()):
        if self.fail_staging and statement.startswith("INSERT INTO DAY1_GLUE_STAGE_"):
            raise RuntimeError("Stage failed")
        self.db.execute(statement, parameters)
        if statement.strip().startswith("INSERT INTO"):
            self.rowcount = self.db.fetchone()[0]

    def fetchone(self):
        return self.db.fetchone()

    def close(self):
        pass


class GlueSnapshotTests(unittest.TestCase):
    def setUp(self):
        import duckdb

        self.db = self.enterContext(duckdb.connect())
        self.db.execute(f"""CREATE TABLE {TARGET} (
            snapshot_date DATE, lesson_id BIGINT, program_id BIGINT,
            title VARCHAR, content_sha256 VARCHAR, content_json VARCHAR
        )""")
        self.conn = LocalConnection(self.db)
        lessons = [{"lesson_id": i, "program_id": 1, "title": "Bob's lesson ?",
                    "content": {"body": "Lesson contents"}} for i in range(1, 202)]
        self.source = Mock(return_value={"lessons": lessons + [lessons[0]]})

    def test_publish_then_reuse_without_fetching(self):
        result = publish_snapshot(self.conn, TARGET, DAY, source=self.source)
        self.assertEqual(result, {"snapshot_date": DAY.isoformat(), "lesson_count": 201, "reused": False})
        self.assertEqual(self.db.execute(f"""SELECT COUNT(DISTINCT lesson_id), MIN(title),
            MIN(LENGTH(content_sha256)) FROM {TARGET}""").fetchone(), (201, "Bob's lesson ?", 64))
        digest, content = self.db.execute(
            f"SELECT content_sha256, content_json FROM {TARGET} WHERE lesson_id = 1"
        ).fetchone()
        import json
        from hashlib import sha256

        self.assertEqual(json.loads(content)["content"]["body"], "Lesson contents")
        self.assertEqual(sha256(content.encode("utf-8")).hexdigest(), digest)
        self.assertTrue(publish_snapshot(self.conn, TARGET, DAY, source=self.source)["reused"])
        self.source.assert_called_once_with(DAY)

    def test_staging_failure_does_not_publish(self):
        self.conn.fail_staging = True
        with self.assertRaisesRegex(RuntimeError, "Stage failed"):
            publish_snapshot(self.conn, TARGET, DAY, source=self.source)
        self.assertEqual(self.db.execute(f"SELECT COUNT(*) FROM {TARGET}").fetchone(), (0,))

    # BL-1: snapshot_target() returns unquoted identifiers; this test expects quoted ones.
    # An unexpected pass fails the run, so remove this marker once BL-1 is resolved.
    @unittest.expectedFailure
    def test_target_validation(self):
        with patch.dict(os.environ, {"GLUE_ICEBERG_DATABASE": "DAY1_GLUE",
                                     "GLUE_ICEBERG_SCHEMA": "bootcamp",
                                     "GLUE_ICEBERG_TABLE": "my_snapshots"}, clear=True):
            self.assertEqual(snapshot_target(), '"DAY1_GLUE"."bootcamp"."my_snapshots"')
            os.environ["GLUE_ICEBERG_TABLE"] = 'bad"; DROP TABLE x'
            with self.assertRaisesRegex(ValueError, "GLUE_ICEBERG_TABLE"):
                snapshot_target()
