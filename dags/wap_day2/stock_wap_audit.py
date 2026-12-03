"""Run the stock WAP audit in Snowflake and fail closed before publish."""
import os
import re
from contextlib import closing
from datetime import date

AUDIT_SQL = """
WITH staged AS (
    SELECT "ticker", "locale", "currency_name", "market", "primary_exchange", "name"
    FROM {table} AT (VERSION => {snapshot_id})
    WHERE "date" = ?
),
baseline AS (
    SELECT COUNT(*) AS previous_rows
    FROM {table} AT (VERSION => {base_id})
    WHERE "date" = DATEADD(day, -1, ?::DATE)
),
{checks_sql}
{result_sql}
"""

CHECKS_SQL = """
checks AS (
    SELECT
        COUNT(*) AS staged_rows,
        COUNT(*) > 0 AS there_is_data,
        COUNT(*) = COUNT(DISTINCT "ticker")
            AND COALESCE(COUNT_IF("ticker" IS NULL OR REGEXP_LIKE("ticker", '[[:space:]]*')), 0) = 0
            AS is_deduplicated,
        COALESCE(COUNT_IF("locale" = 'us' AND COALESCE(UPPER("currency_name"), '') <> 'USD'), 0) = 0
            AS all_us_locales_in_us_currency,
        COALESCE(COUNT_IF("market" = 'stocks' AND
            ("primary_exchange" IS NULL OR REGEXP_LIKE("primary_exchange", '[[:space:]]*'))), 0) = 0
            AS all_stocks_have_exchange,
        COALESCE(COUNT_IF("market" = 'otc' AND
            "primary_exchange" IS NOT NULL AND NOT REGEXP_LIKE("primary_exchange", '[[:space:]]*')), 0) = 0
            AS all_otc_not_on_exchange,
        COALESCE(COUNT_IF("market" = 'stocks' AND
            ("name" IS NULL OR REGEXP_LIKE("name", '[[:space:]]*'))), 0) = 0
            AS all_stocks_have_name
    FROM staged
)
"""

AUDIT_RESULT_SQL = """
SELECT {extra_columns}staged_rows, previous_rows, there_is_data, is_deduplicated,
       all_us_locales_in_us_currency, all_stocks_have_exchange,
       all_otc_not_on_exchange, all_stocks_have_name,
       staged_rows * 100 >= previous_rows * 95 AS tickers_are_growing
FROM checks CROSS JOIN baseline
"""

CHECK_NAMES = (
    "there_is_data", "is_deduplicated", "all_us_locales_in_us_currency",
    "all_stocks_have_exchange", "all_otc_not_on_exchange", "all_stocks_have_name",
    "tickers_are_growing",
)


def _table_name(glue_target):
    database = os.environ.get("GLUE_ICEBERG_DATABASE", "").strip()
    if not database:
        raise ValueError("Set GLUE_ICEBERG_DATABASE to the Snowflake database linked to AWS Glue")
    # Glue namespaces and table names are case-sensitive in the linked database.
    parts = [database, *glue_target.split(".")]
    if len(parts) != 3 or not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", p) for p in parts):
        raise ValueError("Invalid Snowflake database or Glue database.table identifier")
    return ".".join(f'{part}' for part in parts)


def _snapshot_id(value):
    # Snowflake's VERSION selector takes an integer literal, not a string.
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError("Expected a positive Iceberg snapshot ID")
    return value


def audit(conn, candidate):
    day = date.fromisoformat(candidate["date"])
    query = AUDIT_SQL.format(
        table=_table_name(candidate["target"]),
        snapshot_id=_snapshot_id(candidate["snapshot_id"]),
        base_id=_snapshot_id(candidate["base_id"]),
        checks_sql=CHECKS_SQL,
        result_sql=AUDIT_RESULT_SQL.format(extra_columns=""),
    )
    with closing(conn.cursor()) as cursor:
        cursor.execute(query, (day, day))
        staged_rows, previous_rows = require_audit_pass(cursor.fetchone(), day)
    return {**candidate, "rows": staged_rows, "previous_rows": previous_rows}


def require_audit_pass(row, day):
    if row is None or len(row) != len(CHECK_NAMES) + 2:
        raise RuntimeError("Snowflake stock audit did not return the expected result")
    staged_rows, previous_rows, *checks = row
    failed = [name for name, passed in zip(CHECK_NAMES, checks) if passed is not True]
    if failed:
        raise ValueError(f"Stock audit failed for {day} ({staged_rows} rows): {', '.join(failed)}")
    return staged_rows, previous_rows
