"""Write a frozen live lesson snapshot through Snowflake into Glue-backed Iceberg."""
import os
import re
from contextlib import closing
from uuid import uuid4

from dataexpert_day1.capture import normalize, source_payload

INTEGRATION = "GLUE_ICEBERG_INT"
TARGET_KEYS = ("GLUE_ICEBERG_DATABASE", "GLUE_ICEBERG_SCHEMA", "GLUE_ICEBERG_TABLE")


def snapshot_target():
    parts = []
    for key in TARGET_KEYS:
        value = os.environ.get(key, "").strip()
        # Linked Glue namespaces and tables use lowercase, quoted names.
        pattern = r"[A-Za-z_][A-Za-z0-9_]*" if key == TARGET_KEYS[0] else r"[a-z_][a-z0-9_]*"
        if not re.fullmatch(pattern, value):
            raise ValueError(
                f"Set {key} in .env to your assigned Snowflake identifier "
                f"for the {INTEGRATION} target (lowercase for schema and table)."
            )
        parts.append(f'"{value}"')
    return ".".join(parts)


def read_snapshot(conn, target, day):
    """Read one date from the assigned Glue table, without refreshing the API."""
    columns = ("snapshot_date", "lesson_id", "program_id", "title", "content_sha256")
    with closing(conn.cursor()) as cursor:
        cursor.execute(
            f'''SELECT "snapshot_date", "lesson_id", "program_id", "title", "content_sha256"
                FROM {target} WHERE "snapshot_date" = ?''',
            (day,),
        )
        rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
    if not rows:
        raise ValueError(f"No Glue snapshot for {day}. Run dataexpert_glue_iceberg_snapshots on that UTC day.")
    return rows


def publish_snapshot(conn, target, day, source=source_payload):
    """Keep the first complete snapshot for a date. Use one writer per target."""
    stage = f"DAY1_GLUE_STAGE_{uuid4().hex.upper()}"
    columns = '"snapshot_date", "lesson_id", "program_id", "title", "content_sha256", "content_json"'
    with closing(conn.cursor()) as cursor:
        cursor.execute(f'SELECT COUNT(*) FROM {target} WHERE "snapshot_date" = ?', (day,))
        existing = cursor.fetchone()[0]
        if existing:
            return {"snapshot_date": day.isoformat(), "lesson_count": existing, "reused": True}

        rows = normalize(source(day), include_content=True)
        # Stage in the regular Snowflake session schema, not in the linked database.
        # This temporary table is dropped when the DAG closes the connection.
        cursor.execute(f"""
            CREATE TEMP TABLE {stage} (
                "snapshot_date" DATE, "lesson_id" BIGINT, "program_id" BIGINT,
                "title" VARCHAR, "content_sha256" VARCHAR, "content_json" VARCHAR
            )
        """)
        for offset in range(0, len(rows), 200):
            batch = rows[offset:offset + 200]
            placeholders = ", ".join(["(?, ?, ?, ?, ?, ?)"] * len(batch))
            values = tuple(
                value for row in batch for value in (
                    day, row["lesson_id"], row["program_id"], row["title"],
                    row["content_sha256"], row["content_json"]
                )
            )
            cursor.execute(f"INSERT INTO {stage} ({columns}) VALUES {placeholders}", values)

        # One autocommit statement publishes the complete partition or none of it.
        cursor.execute(f"""
            INSERT INTO {target} ({columns})
            SELECT {columns} FROM {stage}
            WHERE NOT EXISTS (
                SELECT 1 FROM {target} WHERE "snapshot_date" = ?
            )
        """, (day,))
        inserted = cursor.rowcount
        if inserted == len(rows):
            return {"snapshot_date": day.isoformat(), "lesson_count": inserted, "reused": False}
        if inserted == 0:
            cursor.execute(f'SELECT COUNT(*) FROM {target} WHERE "snapshot_date" = ?', (day,))
            existing = cursor.fetchone()[0]
            if existing:
                return {"snapshot_date": day.isoformat(), "lesson_count": existing, "reused": True}
        raise RuntimeError(f"Unexpected Glue snapshot insert count for {day}: {inserted}")
