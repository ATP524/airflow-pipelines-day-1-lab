"""Publish one Iceberg capture as a single Snowflake transaction."""
import os
from datetime import timedelta

from dataexpert_day1.capture import PROJECT

SQL = PROJECT / "sql"
TABLES = ("lesson_daily", "program_daily", "program_cumulative", "snapshot_days")


def connect():
    import snowflake.connector

    pat = os.environ.get("SNOWFLAKE_PAT", "").strip()
    password = pat or os.environ.get("SNOWFLAKE_PASSWORD")
    if not password:
        raise ValueError(
            "Snowflake credentials are missing. Get your PAT at "
            "https://www.dataexpert.io/onboarding?program_id=908 and set "
            "SNOWFLAKE_PAT in your local .env, then restart Astro."
        )

    config = {}
    missing = []
    for name in ("account", "user", "warehouse", "database", "schema", "role"):
        key = f"SNOWFLAKE_{name.upper()}"
        value = os.environ.get(key, "").strip()
        if value:
            config[name] = value
        else:
            missing.append(key)
    if missing:
        raise ValueError(f"Set these Snowflake settings in .env: {', '.join(missing)}")

    # Snowflake's Python connector accepts a PAT in the password field.
    return snowflake.connector.connect(
        **config, password=password, paramstyle="qmark", autocommit=True
    )


def setup(cursor):
    # Keep DDL outside the transaction: Snowflake DDL commits implicitly.
    for statement in (SQL / "setup.sql").read_text().split(";"):
        if statement.strip():
            cursor.execute(statement)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate(cursor, mode, day, expected):
    args = (mode, day)
    cursor.execute(
        "SELECT COUNT(*), COUNT(DISTINCT lesson_id) FROM lesson_daily "
        "WHERE source_mode = ? AND snapshot_date = ?", args,
    )
    require(cursor.fetchone() == (expected, expected), "Lesson count or grain mismatch")
    for table in ("program_daily", "program_cumulative"):
        cursor.execute(
            f"SELECT COUNT(*), COUNT(DISTINCT program_id), COALESCE(SUM(lesson_count), 0) "
            f"FROM {table} WHERE source_mode = ? AND snapshot_date = ?", args,
        )
        count, distinct, lessons = cursor.fetchone()
        require(count == distinct and lessons == expected, f"{table}: grain or count mismatch")
    cursor.execute(
        "SELECT COUNT(*) FROM program_cumulative WHERE source_mode = ? AND snapshot_date = ? "
        "AND (first_seen > last_seen OR last_seen > snapshot_date OR days_present < 1 "
        "OR lesson_days < lesson_count OR (lesson_count > 0 AND last_seen <> snapshot_date))",
        args,
    )
    require(cursor.fetchone()[0] == 0, "Invalid cumulative state")


def publish(conn, day, rows):
    require(bool(rows), "No Iceberg capture to publish")
    # Preserve the source_mode column for existing warehouse tables and queries.
    mode = "live"
    require(all(row["snapshot_date"] == day for row in rows), "Mixed capture dates")
    previous_day = day - timedelta(days=1)
    args = (mode, day)
    cursor = conn.cursor()
    try:
        setup(cursor)
        cursor.execute("BEGIN")
    except Exception:
        cursor.close()
        raise
    try:
        cursor.execute("SELECT MAX(snapshot_date) FROM snapshot_days WHERE source_mode = ? AND snapshot_date < ?", args)
        previous = cursor.fetchone()[0]
        cursor.execute("SELECT MIN(snapshot_date) FROM snapshot_days WHERE source_mode = ? AND snapshot_date > ?", args)
        later = cursor.fetchone()[0]
        cursor.execute("SELECT COUNT(*) FROM snapshot_days WHERE source_mode = ? AND snapshot_date = ?", args)
        replay = cursor.fetchone()[0] == 1
        require(previous in (None, previous_day), f"Missing {previous_day}; publish dates in order")
        require(replay or later is None, "Cannot insert a new date before published successors")
        for table in TABLES:
            cursor.execute(f"DELETE FROM {table} WHERE source_mode = ? AND snapshot_date = ?", args)
        for offset in range(0, len(rows), 200):
            batch = rows[offset:offset + 200]
            placeholders = ", ".join(["(?, ?, ?, ?, ?)"] * len(batch))
            values = tuple(
                value for row in batch
                for value in (*args, row["lesson_id"], row["program_id"], row["title"])
            )
            cursor.execute(f"INSERT INTO lesson_daily VALUES {placeholders}", values)
        base = (mode, day, mode, previous_day, mode, day)
        cursor.execute((SQL / "program_daily.sql").read_text(), base)
        cursor.execute((SQL / "program_cumulative.sql").read_text(), (*base, day, day))
        validate(cursor, mode, day, len(rows))
        cursor.execute("INSERT INTO snapshot_days VALUES (?, ?)", args)
        cursor.execute("COMMIT")
    except Exception:
        cursor.execute("ROLLBACK")
        raise
    finally:
        cursor.close()
