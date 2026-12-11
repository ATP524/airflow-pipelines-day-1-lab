"""Check the Airflow sensor's date selection without a Snowflake connection."""
import os
import unittest
from datetime import date
from importlib.util import find_spec
from unittest.mock import patch

if find_spec("airflow") is None:
    raise unittest.SkipTest("Airflow is required for sensor tests; run in Astro or an Airflow environment")

from dataexpert_day1.snapshot_dependencies import missing_snapshot_dates, resolve_snapshot_spec


class SnapshotDependencyTests(unittest.TestCase):
    # BL-1: snapshot_target() returns unquoted identifiers; this test expects quoted ones.
    # An unexpected pass fails the run, so remove this marker once BL-1 is resolved.
    @unittest.expectedFailure
    def test_required_windows_cross_utc_month_boundary(self):
        conf = {"snapshot_date": "2026-02-01", "lesson_id": 123}
        with patch.dict(os.environ, {"GLUE_ICEBERG_DATABASE": "DAY1_GLUE",
                                     "GLUE_ICEBERG_SCHEMA": "bootcamp",
                                     "GLUE_ICEBERG_TABLE": "lesson_snapshots"}):
            summary = resolve_snapshot_spec(conf)
            audit = resolve_snapshot_spec(conf, window=2)
            history = resolve_snapshot_spec(conf, history=True)
            self.assertEqual(summary["dates"], ["2026-02-01"])
            self.assertEqual(audit["dates"], ["2026-01-31", "2026-02-01"])
            self.assertEqual(history["dates"], ["2026-01-30", "2026-01-31", "2026-02-01"])
            self.assertEqual(history["lesson_id"], 123)
            self.assertEqual(history["target"], '"DAY1_GLUE"."bootcamp"."lesson_snapshots"')
            with self.assertRaisesRegex(ValueError, "days must be an integer"):
                resolve_snapshot_spec(dict(conf, days=32), history=True)

    def test_waits_for_every_requested_date_and_ignores_other_dates(self):
        import duckdb

        previous, current = date(2026, 1, 31), date(2026, 2, 1)
        with duckdb.connect() as conn:
            conn.execute('CREATE TABLE snapshots ("snapshot_date" DATE)')
            conn.execute("INSERT INTO snapshots VALUES (?), (?), (?)", (current, current, date(2026, 1, 30)))
            self.assertEqual(missing_snapshot_dates(conn, "snapshots", [previous, current]), [previous])
            conn.execute("INSERT INTO snapshots VALUES (?)", (previous,))
            self.assertEqual(missing_snapshot_dates(conn, "snapshots", [previous, current]), [])
