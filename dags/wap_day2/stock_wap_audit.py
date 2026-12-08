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
     checks as (
                 SELECT
                     COUNT(1) AS staged_rows,
                     COUNT(1) > 0 as there_is_data,
                     COUNT(1) = COUNT(DISTINCT "ticker") as there_is_no_duplicates,
                     COUNT(CASE WHEN "ticker" IS NULL THEN 1 END) = 0 as ticker_is_always_not_null,
                     COUNT(CASE WHEN "locale" = 'us' AND UPPER("currency_name") <> 'USD' and "market" <> 'indices' THEN 1 END) = 0 as all_us_stocks_in_usd,
                     COUNT(CASE WHEN "market" = 'otc' AND COALESCE("primary_exchange", 'empty') NOT IN ('Grey Market', 'OTC Link') THEN 1 END) = 0 as all_otc_stocks_in_grey_or_otc,
                     COUNT(CASE WHEN "market" IN ('crypto', 'indices', 'fx') AND "primary_exchange" IS NOT NULL THEN 1 END) = 0 as all_crypto_indices_and_fx_have_no_exchange
                 FROM staged
             )
"""

AUDIT_RESULT_SQL = """
SELECT {extra_columns}staged_rows, previous_rows,
       there_is_data, there_is_no_duplicates, ticker_is_always_not_null, all_us_stocks_in_usd,
       all_otc_stocks_in_grey_or_otc, all_crypto_indices_and_fx_have_no_exchange,
       staged_rows * 100 >= previous_rows * 95 AS tickers_are_growing
FROM checks CROSS JOIN baseline
"""

CHECK_NAMES = (
    "there_is_data", "there_is_no_duplicates", "ticker_is_always_not_null",
    "all_us_stocks_in_usd", "all_otc_stocks_in_grey_or_otc", "all_crypto_indices_and_fx_have_no_exchange",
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
