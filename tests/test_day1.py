"""Local tests for Snowflake connection settings and warehouse SQL."""
import os
import unittest
from datetime import date, timedelta
from functools import partial
from unittest.mock import patch

from dataexpert_day1.warehouse import connect, publish as publish_snapshot
from dataexpert_publish_analytics import PROGRAM_CUMULATIVE_SQL, PROGRAM_DAILY_SQL

publish = partial(
    publish_snapshot, daily_sql=PROGRAM_DAILY_SQL, cumulative_sql=PROGRAM_CUMULATIVE_SQL
)

D1 = date(2026, 1, 1)
D2 = D1 + timedelta(days=1)
D3 = D2 + timedelta(days=1)


class WarehouseConnectionTests(unittest.TestCase):
    config = {
        "account": "org-account",
        "user": "lab_user",
        "warehouse": "lab_warehouse",
        "database": "lab_database",
        "schema": "lab_schema",
        "role": "lab_role",
    }

    def setUp(self):
        env = {f"SNOWFLAKE_{key.upper()}": value for key, value in self.config.items()}
        self.enterContext(patch.dict(os.environ, env, clear=True))
        self.driver_connect = self.enterContext(patch("snowflake.connector.connect"))

    def test_pat_takes_precedence(self):
        os.environ.update(SNOWFLAKE_PAT="fake-pat ", SNOWFLAKE_PASSWORD="old-password")
        self.assertIs(connect(), self.driver_connect.return_value)
        self.driver_connect.assert_called_once_with(
            **self.config, password="fake-pat", paramstyle="qmark", autocommit=True
        )

    def test_blank_pat_falls_back_to_password(self):
        os.environ.update(SNOWFLAKE_PAT=" ", SNOWFLAKE_PASSWORD="old-password")
        connect()
        self.driver_connect.assert_called_once_with(
            **self.config, password="old-password", paramstyle="qmark", autocommit=True
        )

    def test_missing_credentials_point_to_onboarding(self):
        with self.assertRaisesRegex(ValueError, r"program_id=908.*SNOWFLAKE_PAT"):
            connect()
        self.driver_connect.assert_not_called()

    def test_missing_connection_settings_are_named(self):
        os.environ.update(SNOWFLAKE_PAT="fake-pat", SNOWFLAKE_ROLE="")
        del os.environ["SNOWFLAKE_ACCOUNT"]
        with self.assertRaisesRegex(ValueError, "SNOWFLAKE_ACCOUNT, SNOWFLAKE_ROLE"):
            connect()
        self.driver_connect.assert_not_called()


class WarehouseTests(unittest.TestCase):
    def test_roll_forward_gap_rollback_and_old_replay(self):
        import duckdb

        def rows(day):
            data = {
                D1: [(101, 10), (102, 10), (201, 20)],
                D2: [(101, 10), (103, 10), (301, 30)],
                D3: [(102, 10), (201, 20), (202, 20)],
            }
            return [dict(snapshot_date=day, lesson_id=lesson, program_id=program, title=str(lesson))
                    for lesson, program in data[day]]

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
            publish(conn, D1, rows(D1))
            first = state(db)
            with self.assertRaisesRegex(ValueError, "Missing"):
                publish(conn, D3, rows(D3))
            self.assertEqual(state(db), first)
            publish(conn, D2, rows(D2))
            publish(conn, D3, rows(D3))
            expected = state(db)
            self.assertEqual(db.execute(
                "SELECT program_id, lesson_count, added_lessons, removed_lessons "
                "FROM program_daily WHERE snapshot_date = ? ORDER BY program_id", [D2]
            ).fetchall(), [(10, 2, 1, 1), (20, 0, 0, 1), (30, 1, 1, 0)])
            self.assertEqual(db.execute(
                "SELECT program_id, lesson_count, first_seen, last_seen, days_present, lesson_days "
                "FROM program_cumulative WHERE snapshot_date = ? ORDER BY program_id", [D3]
            ).fetchall(), [(10, 1, D1, D3, 3, 5), (20, 2, D1, D3, 2, 3), (30, 0, D2, D2, 1, 1)])
            publish(conn, D2, rows(D2))
            self.assertEqual(state(db), expected)
            with self.assertRaisesRegex(ValueError, "Lesson count or grain mismatch"):
                publish(conn, D2, rows(D2) * 2)
            self.assertEqual(state(db), expected)
