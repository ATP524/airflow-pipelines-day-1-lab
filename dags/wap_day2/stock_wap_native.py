"""Stock WAP using native Snowflake tables and transactional DML."""
import re
from contextlib import closing, contextmanager
from datetime import date
from hashlib import sha256

from wap_day2.stock_wap import dedupe_and_clean
from wap_day2.stock_wap_audit import AUDIT_RESULT_SQL, CHECKS_SQL, require_audit_pass
from wap_day2.stock_wap_feed import FIELDS, fetch_tickers

TARGET = "STOCK_WAP_PUBLISHED"
COLUMNS = ", ".join(f'"{field}"' for field in FIELDS)
VALUE_ROW = "(" + ", ".join("?" for _ in FIELDS) + ")"


def _stage_name(run_id):
    return f"STOCK_WAP_STAGE_{sha256(run_id.encode()).hexdigest()[:32].upper()}"


def _candidate(candidate):
    stage = candidate["stage"]
    if not re.fullmatch(r"STOCK_WAP_STAGE_[0-9A-F]{32}", stage):
        raise ValueError("Invalid Snowflake staging table name")
    return stage, date.fromisoformat(candidate["date"])


@contextmanager
def _transaction(cursor):
    cursor.execute("BEGIN")
    try:
        yield
        cursor.execute("COMMIT")
    except Exception:
        cursor.execute("ROLLBACK")
        raise


def write(conn, day, run_id, fetch=fetch_tickers):
    # Same cleaning as the Iceberg DAG, so both audits see the same rows.
    rows = dedupe_and_clean(fetch(day))
    if not rows:
        raise ValueError(f"The ticker API returned no rows for {day}")
    stage = _stage_name(run_id)
    # Snowflake DDL commits implicitly, so create the table before BEGIN.
    with closing(conn.cursor()) as cursor:
        cursor.execute(f"CREATE TRANSIENT TABLE IF NOT EXISTS {stage} LIKE {TARGET}")
        with _transaction(cursor):
            cursor.execute(f"DELETE FROM {stage}")
            for offset in range(0, len(rows), 250):
                batch = rows[offset:offset + 250]
                values = ", ".join([VALUE_ROW] * len(batch))
                params = tuple(
                    day if field == "date" else row.get(field)
                    for row in batch for field in FIELDS
                )
                cursor.execute(f"INSERT INTO {stage} ({COLUMNS}) VALUES {values}", params)
    return {"stage": stage, "date": day.isoformat()}


def _audit(cursor, source, day):
    result_sql = AUDIT_RESULT_SQL.format(extra_columns="row_hash, ")
    cursor.execute(f"""
WITH staged AS (
    SELECT {COLUMNS} FROM {source} WHERE "date" = ?
),
baseline AS (
    SELECT COUNT(*) AS previous_rows
    FROM {TARGET} WHERE "date" = DATEADD(day, -1, ?::DATE)
),
{CHECKS_SQL}
{result_sql}
CROSS JOIN (SELECT HASH_AGG(*) AS row_hash FROM staged) AS fingerprint
""", (day, day))
    row = cursor.fetchone()
    if not row or row[0] is None:
        raise RuntimeError("Snowflake stock audit did not return a fingerprint")
    return (*require_audit_pass(row[1:], day), row[0])


def audit(conn, candidate):
    stage, day = _candidate(candidate)
    with closing(conn.cursor()) as cursor:
        rows, previous_rows, fingerprint = _audit(cursor, stage, day)
    return {**candidate, "rows": rows, "previous_rows": previous_rows, "fingerprint": fingerprint}


def publish(conn, audited):
    stage, day = _candidate(audited)
    with closing(conn.cursor()) as cursor:
        with _transaction(cursor):
            cursor.execute(f'DELETE FROM {TARGET} WHERE "date" = ?', (day,))
            cursor.execute(
                f'INSERT INTO {TARGET} ({COLUMNS}) SELECT {COLUMNS} FROM {stage} WHERE "date" = ?',
                (day,),
            )
            # Check the rows actually copied before committing the replacement.
            rows, _, fingerprint = _audit(cursor, TARGET, day)
            if (rows, fingerprint) != (audited["rows"], audited["fingerprint"]):
                raise ValueError("The staged rows changed after audit; rerun the audit before publishing")
    return audited
