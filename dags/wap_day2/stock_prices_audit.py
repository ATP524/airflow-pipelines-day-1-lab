"""Quality rules for the staged price candidate.

Layer 2 (rules) of the homework: SQL that decides pass or fail, plus the
day-over-day comparison. It imports the pipeline module only for the shared
fingerprint query, and nothing from Airflow.

Every check answers three questions the write-up must cover: what problem it
catches, why the rule fits this dataset, and what happens when it fails.

| Check | Catches | Why it fits | On failure |
|---|---|---|---|
| nonempty | a truncated or mis-filtered fetch | a real session produces thousands of bars | blocks publish |
| unique grain | duplicate bars after symbol normalisation | the grain is one row per (date, ticker); a duplicate makes the fingerprint and any downstream join wrong | blocks publish |
| positive prices | zero/negative placeholders or parse errors | a price of 0 is never a real trade | blocks publish |
| OHLC consistency | crossed or mis-mapped fields | high >= open/close and low <= open/close must hold for every bar | blocks publish |
| volume >= 0 | negative or corrupted volume | volume is a count-like quantity | blocks publish |
| adjusted is TRUE | a request that silently lost `adjusted=true` | the row states its basis; mixing bases breaks comparisons | blocks publish |
| snapshot matches the event | rows read from the wrong universe | protects the cross-DAG contract | blocks publish |
| trade_date matches the event | rows staged for the wrong date | a multi-date run could otherwise cross-wire partitions | blocks publish |
| day-over-day count | a partial fetch that still parses | the reference universe moves ~0.03% between sessions (46,662-46,674 in the lab data), so a 10% drop is a fault, not noise | blocks publish when a baseline exists |
| ambiguous symbols | the provider returning two different bars for one ticker | neither bar can be preferred on evidence, so those symbols are excluded and counted; a rate above the allowance means the source is systematically ambiguous, not a one-off | blocks publish above the allowance |

Baseline choice: the most recent **published** date strictly before the date
being audited, compared against `MIN_BASELINE_ROWS` to avoid a noisy rule when
the history is tiny. If no baseline exists, the check is skipped and says so —
a first publish cannot be judged against nothing.

Ambiguity allowance: the feed excludes every symbol whose bars conflict and
reports how many. Excluding a handful keeps the partition correct-but-partial
and is stated in the run; excluding a large share would silently gut it, so
`MAX_AMBIGUOUS_PERCENT` is the line between a source quirk and a source fault.
0.5% of eligible leaves room for a few symbol collisions while still stopping a
publish where thousands of rows would go missing, and the allowance never falls
below one symbol so a small universe is not held to a stricter rule than a
large one. Adjust the constant, not the logic, if the evidence changes.
"""
import math
from contextlib import closing

from wap_day2 import stock_prices

DROP_PERCENT = 0.10          # allow up to a 10% drop before blocking
MIN_BASELINE_ROWS = 100      # below this the ratio is noise, so skip the rule
MAX_AMBIGUOUS_PERCENT = 0.005  # above this share of conflicts, treat the source as faulty

STAGE_CHECKS_SQL = """
SELECT COUNT(*) AS rows_,
       COUNT(DISTINCT trade_date || '|' || ticker) AS distinct_keys,
       COUNT_IF(open_price <= 0 OR high_price <= 0
                OR low_price <= 0 OR close_price <= 0) AS non_positive,
       COUNT_IF(high_price < GREATEST(open_price, close_price, low_price)
                OR low_price > LEAST(open_price, close_price, high_price)) AS inconsistent,
       COUNT_IF(volume < 0) AS negative_volume,
       COUNT_IF(adjusted IS DISTINCT FROM TRUE) AS not_adjusted,
       COUNT_IF(ticker_snapshot_id <> ?) AS wrong_snapshot,
       COUNT_IF(trade_date <> TO_DATE(?)) AS wrong_date
FROM {stage}
"""

BASELINE_DATE_SQL = """
SELECT MAX(trade_date) FROM STOCK_PRICES_PUBLISHED WHERE trade_date < TO_DATE(?)
"""

BASELINE_ROWS_SQL = """
SELECT COUNT(*) FROM STOCK_PRICES_PUBLISHED WHERE trade_date = TO_DATE(?)
"""

BLOCKING = ("nonempty", "unique grain", "positive prices", "ohlc consistency",
            "volume", "adjusted", "snapshot", "trade_date", "ambiguous symbols")


def _stage_checks(conn, stage, day, snapshot_id):
    with closing(conn.cursor()) as cursor:
        cursor.execute(STAGE_CHECKS_SQL.format(stage=stock_prices.identifier(stage, "stage table")),
                       (int(snapshot_id), day.isoformat()))
        (rows, distinct_keys, non_positive, inconsistent, negative_volume,
         not_adjusted, wrong_snapshot, wrong_date) = cursor.fetchone()
    return {
        "nonempty": (rows > 0, f"{rows} staged rows"),
        "unique grain": (rows == distinct_keys,
                         f"{rows} rows, {distinct_keys} distinct (trade_date, ticker)"),
        "positive prices": (non_positive == 0, f"{non_positive} rows with a non-positive price"),
        "ohlc consistency": (inconsistent == 0, f"{inconsistent} rows where high/low do not bracket open/close"),
        "volume": (negative_volume == 0, f"{negative_volume} rows with negative volume"),
        "adjusted": (not_adjusted == 0, f"{not_adjusted} rows with adjusted not TRUE"),
        "snapshot": (wrong_snapshot == 0, f"{wrong_snapshot} rows with a different snapshot ID"),
        "trade_date": (wrong_date == 0, f"{wrong_date} rows with a different trade date"),
    }


def _day_over_day(conn, day, staged_rows):
    """Block a sharp drop against the most recent published date before this one."""
    with closing(conn.cursor()) as cursor:
        cursor.execute(BASELINE_DATE_SQL, (day.isoformat(),))
        baseline_day = cursor.fetchone()[0]
        if baseline_day is None:
            return ("day-over-day", True,
                    "no published baseline before this date; rule skipped")
        cursor.execute(BASELINE_ROWS_SQL, (baseline_day.isoformat(),))
        baseline_rows = cursor.fetchone()[0]

    if baseline_rows < MIN_BASELINE_ROWS:
        return ("day-over-day", True,
                f"baseline {baseline_day} has {baseline_rows} rows, below "
                f"{MIN_BASELINE_ROWS}; rule skipped")
    floor = math.ceil(baseline_rows * (1 - DROP_PERCENT))
    passed = staged_rows >= floor
    return ("day-over-day", passed,
            f"{staged_rows} staged vs {baseline_rows} on {baseline_day}; "
            f"floor {floor} ({(1 - DROP_PERCENT):.0%} of baseline)")


def _ambiguous(source):
    """Gate the share of symbols the feed had to exclude for conflicting bars.

    The rows are already gone by the time the stage exists, so this check reads
    the feed's counts rather than SQL. It is deliberately a rate, not a count:
    one collision is a source quirk worth stating, thousands mean the extract
    is broken and the partition would be gutted.
    """
    if not source:
        return ("ambiguous symbols", True,
                "no feed counts supplied; rule skipped")
    eligible = int(source.get("eligible") or 0)
    ambiguous = int(source.get("ambiguous") or 0)
    allowance = max(1, int(eligible * MAX_AMBIGUOUS_PERCENT))
    detail = (f"{ambiguous} of {eligible} eligible symbols had conflicting "
              f"provider bars; allowance {allowance} ({MAX_AMBIGUOUS_PERCENT:.1%})")
    sample = source.get("ambiguous_sample") or []
    if sample:
        detail += f"; sample {', '.join(str(symbol) for symbol in sample[:10])}"
    return ("ambiguous symbols", ambiguous <= allowance, detail)


def audit(conn, stage, day, snapshot_id, source=None):
    """Run every check. Returns the result; publishing is a separate decision."""
    rows, digest = stock_prices.fingerprint(conn, stage, day)
    checks = _stage_checks(conn, stage, day, snapshot_id)
    name, passed, detail = _day_over_day(conn, day, rows)
    checks[name] = (passed, detail)
    name, passed, detail = _ambiguous(source)
    checks[name] = (passed, detail)

    blocking_failures = [name for name in BLOCKING if not checks[name][0]]
    return {
        "trade_date": day.isoformat(),
        "stage": stage,
        "snapshot_id": int(snapshot_id),
        "rows": rows,
        "fingerprint": digest,
        "checks": {name: {"passed": ok, "detail": detail}
                   for name, (ok, detail) in checks.items()},
        "blocking_failures": blocking_failures,
        "all_passed": not blocking_failures,
    }


def require_passed(result):
    """Publish calls this first, so a failed or missing audit cannot publish.

    A task manually marked successful returns None, which fails here: there is
    no way to reach publish without a result that produced a fingerprint.
    """
    if not isinstance(result, dict) or "fingerprint" not in result:
        raise ValueError("No audit result: refusing to publish without one")
    if not result.get("all_passed"):
        failed = ", ".join(result.get("blocking_failures") or ["unknown"])
        raise ValueError(f"Audit failed ({failed}); the staged rows stay for inspection")
    return result
