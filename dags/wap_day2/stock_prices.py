"""Read the published ticker universe, stage price candidates, publish one date.

Layer 3 (pipeline) of the homework: it uses the feed (layer 1) and the audit
rules (layer 2), and knows nothing about Airflow. Every function takes an open
Snowflake connection, so tests can drive it with a fake cursor.

Three guarantees the homework grades:

1. **The universe comes from the event's snapshot**, never from ``main``. A
   newer upstream publish can replace the universe, so reading ``main`` would
   stage prices for tickers that were not published on that date.
2. **Staging is per run and transient.** ``STOCK_PRICES_STAGE_<run>`` is created
   with CREATE OR REPLACE, so a retry of the same run rebuilds its own candidate
   and cannot touch the published table.
3. **Publish is one transaction per date**: delete the date, insert the audited
   rows, re-verify count and fingerprint, commit or roll back. DDL stays outside
   because Snowflake commits implicitly on DDL.

Identifier safety: the event's ``target`` is external input. Each part is
validated against a plain-identifier pattern and quoted, and the snapshot ID is
coerced to ``int`` before it reaches the ``AT (VERSION => …)`` clause.
"""
import os
import re
from contextlib import closing

IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*\Z")
STAGE_PREFIX = "STOCK_PRICES_STAGE_"

# BL-12: the ticker feed uses both spellings for the same currency. Filtering on
# 'usd' alone silently drops rows, so the documented variant is accepted here.
USD_VALUES = ("usd", "united states dollar")

FINGERPRINT_SQL = """
SELECT COUNT(*) AS rows_,
       HASH_AGG(trade_date, ticker, open_price, high_price, low_price,
                close_price, volume, ticker_snapshot_id, adjusted) AS fingerprint
FROM {table}
WHERE trade_date = TO_DATE(?)
"""


def identifier(value, name):
    if not isinstance(value, str) or not IDENTIFIER.match(value):
        raise ValueError(f"{name} is not a plain identifier: {value!r}")
    return f'"{value}"'


def linked_table(target):
    """Snowflake name for the linked Iceberg table named by the asset event.

    The event carries the Glue target (``schema.table``); Snowflake exposes it
    under the database configured by GLUE_ICEBERG_DATABASE.
    """
    parts = str(target).split(".")
    if len(parts) != 2:
        raise ValueError(f"asset target must be schema.table, got {target!r}")
    database = os.environ.get("GLUE_ICEBERG_DATABASE", "").strip()
    if not database:
        raise ValueError("GLUE_ICEBERG_DATABASE is not set")
    schema, table = parts
    return ".".join((identifier(database, "GLUE_ICEBERG_DATABASE"),
                     identifier(schema, "target schema"),
                     identifier(table, "target table")))


class SnapshotNotVisible(ValueError):
    """Snowflake cannot see the snapshot yet, or the ID is wrong.

    Both look identical on the wire (004580), so the caller retries; only the
    timeout can tell them apart from the outside.
    """


def _is_version_unavailable(error):
    """True for "version id ... is not available in the Iceberg catalog"."""
    if getattr(error, "errno", None) == 4580:
        return True
    return "is not available in the Iceberg catalog" in str(error)


def partition_rows(conn, target, snapshot_id, day):
    """Rows present for one date at one snapshot. 0 means not visible yet."""
    sql = (
        "SELECT COUNT(*) FROM " + linked_table(target)
        + f" AT (VERSION => {int(snapshot_id)}) WHERE \"date\" = TO_DATE(?)"
    )
    try:
        with closing(conn.cursor()) as cursor:
            cursor.execute(sql, (day.isoformat(),))
            return cursor.fetchone()[0]
    except Exception as error:  # noqa: BLE001 - re-raised unless it is 004580
        if _is_version_unavailable(error):
            raise SnapshotNotVisible(str(error)) from error
        raise


def eligible_tickers(conn, target, snapshot_id, day):
    """Distinct published tickers that the price feed may price for this date."""
    placeholders = ", ".join("?" for _ in USD_VALUES)
    sql = (
        "SELECT DISTINCT \"ticker\" FROM " + linked_table(target)
        + f" AT (VERSION => {int(snapshot_id)})"
        + " WHERE \"date\" = TO_DATE(?)"
        + " AND \"active\" = TRUE AND \"market\" = 'stocks' AND \"locale\" = 'us'"
        + f" AND LOWER(TRIM(\"currency_name\")) IN ({placeholders})"
        + " ORDER BY 1"
    )
    with closing(conn.cursor()) as cursor:
        cursor.execute(sql, (day.isoformat(), *USD_VALUES))
        return [row[0] for row in cursor.fetchall()]


def wait_for_snapshot(conn, target, snapshot_id, day, timeout=180, interval=15,
                      sleep=None):
    """Wait until Snowflake can see the partition, then fail naming both values.

    An Iceberg publish can take minutes to appear, and Snowflake reports a
    not-yet-refreshed snapshot exactly like an unknown one (004580), so both are
    retried. Falling back to ``main`` is never an option: main may already hold a
    newer universe than the event named.
    """
    import time

    sleep = sleep or time.sleep
    deadline = time.monotonic() + timeout
    last_error = None
    while True:
        try:
            if partition_rows(conn, target, snapshot_id, day):
                return
        except SnapshotNotVisible as error:
            last_error = str(error)
        if time.monotonic() >= deadline:
            hint = ""
            if int(snapshot_id) % 1000 == 0:
                hint = (
                    " This snapshot ID ends in zeros, which is how a rounded "
                    "browser rendering looks; take the exact value from the "
                    "publish task log or from the asset event over the API."
                )
            raise ValueError(
                f"ticker partition {day} is not visible at snapshot {snapshot_id} "
                f"after {timeout}s; Snowflake may not have refreshed its Iceberg "
                f"metadata yet.{hint} Last error: {last_error}"
            )
        sleep(interval)


def stage_table(run_id):
    """Validated, run-specific transient staging table name."""
    suffix = re.sub(r"[^A-Za-z0-9_]", "_", str(run_id))
    return STAGE_PREFIX + suffix


CREATE_STAGE_SQL = """
CREATE OR REPLACE TRANSIENT TABLE {stage} (
    trade_date          DATE            NOT NULL,
    ticker              VARCHAR(32)     NOT NULL,
    open_price          NUMBER(18, 6)   NOT NULL,
    high_price          NUMBER(18, 6)   NOT NULL,
    low_price           NUMBER(18, 6)   NOT NULL,
    close_price         NUMBER(18, 6)   NOT NULL,
    volume              NUMBER(38, 6)   NOT NULL,
    ticker_snapshot_id  NUMBER(38, 0)   NOT NULL,
    adjusted            BOOLEAN         NOT NULL,
    provider_timestamp  TIMESTAMP_NTZ   NULL,
    vwap                NUMBER(18, 6)   NULL
)
"""

INSERT_STAGE_SQL = """
INSERT INTO {stage}
    (trade_date, ticker, open_price, high_price, low_price, close_price,
     volume, ticker_snapshot_id, adjusted, provider_timestamp, vwap)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def write_stage(conn, stage, rows, snapshot_id):
    """Replace this run's stage table with the candidate rows."""
    identifier(stage, "stage table")
    params = [
        (row["trade_date"], row["ticker"], row["open_price"], row["high_price"],
         row["low_price"], row["close_price"], row["volume"], int(snapshot_id),
         True, row.get("provider_timestamp"), row.get("vwap"))
        for row in rows
    ]
    with closing(conn.cursor()) as cursor:
        cursor.execute(CREATE_STAGE_SQL.format(stage=identifier(stage, "stage table")))
        if params:
            cursor.executemany(INSERT_STAGE_SQL.format(stage=identifier(stage, "stage table")), params)
    return {"stage": stage, "rows": len(params)}


def fingerprint(conn, table, day):
    """(row count, business-column fingerprint) for one date in one table.

    The name is quoted: stage tables are created quoted and therefore keep the
    mixed case of the run ID, while an unquoted reference folds to upper case
    and misses them.
    """
    with closing(conn.cursor()) as cursor:
        cursor.execute(FINGERPRINT_SQL.format(table=identifier(table, "table")),
                       (day.isoformat(),))
        rows, digest = cursor.fetchone()
    return int(rows), str(digest) if digest is not None else None


PUBLISH_SQL = [
    "DELETE FROM STOCK_PRICES_PUBLISHED WHERE trade_date = TO_DATE(?)",
    """
    INSERT INTO STOCK_PRICES_PUBLISHED
        (trade_date, ticker, open_price, high_price, low_price, close_price,
         volume, ticker_snapshot_id, adjusted, provider_timestamp, vwap)
    SELECT trade_date, ticker, open_price, high_price, low_price, close_price,
           volume, ticker_snapshot_id, adjusted, provider_timestamp, vwap
    FROM {stage}
    WHERE trade_date = TO_DATE(?)
    """,
]


def publish(conn, stage, day, expected_rows, expected_fingerprint):
    """Replace exactly one date, verifying the audited result before commit."""
    identifier(stage, "stage table")
    with closing(conn.cursor()) as cursor:
        cursor.execute("BEGIN")
        try:
            cursor.execute(PUBLISH_SQL[0], (day.isoformat(),))
            cursor.execute(PUBLISH_SQL[1].format(stage=identifier(stage, "stage table")),
                           (day.isoformat(),))
            rows, digest = fingerprint(conn, "STOCK_PRICES_PUBLISHED", day)
            if rows != expected_rows or digest != expected_fingerprint:
                raise ValueError(
                    f"publish verification failed for {day}: expected {expected_rows} "
                    f"rows / {expected_fingerprint}, found {rows} / {digest}. "
                    f"Rolled back; the published partition is unchanged."
                )
            cursor.execute("COMMIT")
        except Exception:
            cursor.execute("ROLLBACK")
            raise
    return {"trade_date": day.isoformat(), "rows": rows, "fingerprint": digest}
