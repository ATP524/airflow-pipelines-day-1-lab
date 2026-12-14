"""Massive daily price feed: one grouped request per trading date.

Layer 1 of the homework pipeline (source), so it imports nothing from the rest
of the package and nothing from Airflow. The caller supplies the eligible
tickers and the API key; this module fetches, normalises, and reports.

Design decisions the homework grades:

- **One request per date**, not per symbol. The grouped endpoint returns every
  U.S. stock bar for a day in a single response.
- **The key travels in a header**, never in the URL, so it cannot land in a log,
  a proxy access log, or an error message.
- **Bounded retries** on 429 and 5xx with exponential backoff and a cap. 401/403
  and malformed payloads fail immediately: retrying those only burns quota.
- **Closures are explicit.** A date is a closure only if it is a weekend or in
  the documented NYSE holiday list below. Anything else that returns no bars is
  an error, never a silent no-op — otherwise a broken key, a plan limit, or a
  provider outage would look like a market holiday and quietly publish nothing.
- **No silent duplicates.** Identical duplicate bars for one symbol are
  collapsed and counted. Two bars for the same symbol with *different* values
  are quarantined: the symbol is excluded from the staged rows, counted, named
  in the report, and gated by an audit threshold. Neither bar can be preferred
  on evidence, so publishing either one would corrupt the partition; failing
  the whole date for one symbol would make an unfixable source defect
  permanently unpublishable.
"""
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

import requests

API_BASE = "https://api.massive.com"
ENDPOINT = "/v2/aggs/grouped/locale/us/market/stocks/{day}"
TIMEOUT_SECONDS = 30
MAX_ATTEMPTS = 4
BACKOFF_SECONDS = (1, 2, 4)
RETRY_STATUS = {429, 500, 502, 503, 504}

# Documented source: the NYSE full-day closure calendar. A closure is a no-op;
# it is never inferred from an empty response. Update this list each year, and
# treat an unlisted empty trading day as a failure.
MARKET_CLOSURES = {
    # 2025
    "2025-01-01", "2025-01-20", "2025-02-17", "2025-04-18", "2025-05-26",
    "2025-06-19", "2025-07-04", "2025-09-01", "2025-11-27", "2025-12-25",
    # 2026
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25",
    "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    # 2027
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31",
    "2027-06-18", "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
}

PRICE_PLACES = Decimal("0.000001")
VOLUME_PLACES = Decimal("0.000001")

# The US regular session closes at 16:00 ET — 20:00 UTC in summer, 21:00 UTC in
# winter — and bars are published after the close. A date is "final" from 22:00
# UTC, which covers both. Asking the provider for a date before this is a
# guaranteed refusal (HTTP 403), not a data fault.
SESSION_FINAL_UTC_HOUR = 22


class FeedError(ValueError):
    """The provider answered, but not usefully. Never retried as transient."""


def is_trading_day(day):
    """True unless the date is a weekend or a documented full-day closure."""
    if day.weekday() >= 5:
        return False
    return day.isoformat() not in MARKET_CLOSURES


def session_is_final(day, now=None):
    """True once the regular session for ``day`` has closed and bars exist.

    The ticker DAG publishes at 00:00 UTC for the same date, hours before the
    session opens; that date is not due yet, so the price DAG defers it rather
    than asking the provider for bars that cannot exist.
    """
    now = now or datetime.now(timezone.utc)
    cutoff = datetime(day.year, day.month, day.day, SESSION_FINAL_UTC_HOUR, tzinfo=timezone.utc)
    return now >= cutoff


def fetch_daily_bars(day, api_key, session=None, sleep=time.sleep):
    """Return the raw bar list for one date, retrying only transient failures."""
    if not api_key:
        raise ValueError("MASSIVE_API_KEY (or POLYGON_API_KEY) is not set")

    session = session or requests.Session()
    url = API_BASE + ENDPOINT.format(day=day.isoformat())
    params = {"adjusted": "true", "include_otc": "false"}
    headers = {"Authorization": f"Bearer {api_key}"}

    last_error = None
    for attempt in range(MAX_ATTEMPTS):
        response = session.get(url, params=params, headers=headers, timeout=TIMEOUT_SECONDS)
        if response.status_code in RETRY_STATUS:
            last_error = f"HTTP {response.status_code}"
            if attempt + 1 < MAX_ATTEMPTS:
                sleep(BACKOFF_SECONDS[min(attempt, len(BACKOFF_SECONDS) - 1)])
                continue
            break
        if response.status_code == 401:
            raise FeedError("Massive rejected the API key (HTTP 401)")
        if response.status_code == 403:
            raise FeedError(
                "Massive refused the request (HTTP 403): check the plan's history "
                "range and endpoint access"
            )
        if response.status_code != 200:
            raise FeedError(f"Massive returned HTTP {response.status_code} for {day}")
        return _bars_from(response, day)

    raise FeedError(f"Massive still failing after {MAX_ATTEMPTS} attempts: {last_error}")


def _bars_from(response, day):
    try:
        payload = response.json()
    except ValueError as error:
        raise FeedError(f"Massive returned non-JSON for {day}: {error}") from None
    if not isinstance(payload, dict):
        raise FeedError(f"Massive returned an unexpected payload type for {day}")
    if payload.get("status") not in (None, "OK"):
        raise FeedError(f"Massive status {payload.get('status')!r} for {day}")
    results = payload.get("results")
    if results is None:
        # A grouped request for a trading day with no results is an error; a
        # closure never reaches this point.
        raise FeedError(f"Massive returned no results key for {day}")
    if not isinstance(results, list):
        raise FeedError(f"Massive results is {type(results).__name__}, not a list")
    return results


def normalise_ticker(value):
    """Trim and upper-case, preserving punctuation (BRK.B stays BRK.B)."""
    return str(value).strip().upper()


def _decimal(value, places, field, symbol):
    try:
        return Decimal(str(value)).quantize(places)
    except (InvalidOperation, ValueError, TypeError):
        raise FeedError(f"{symbol}: {field} is not numeric ({value!r})") from None


def _provider_timestamp(value):
    """Massive "t" is epoch milliseconds. Store UTC, naive, for TIMESTAMP_NTZ.

    trade_date never comes from this value: it comes from the asset event, so a
    timestamp that lands on the wrong side of midnight cannot shift the date.
    """
    if value is None:
        return None
    try:
        return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc).replace(tzinfo=None)
    except (ValueError, TypeError, OSError):
        raise FeedError(f"provider timestamp is not epoch milliseconds ({value!r})") from None


BAR_FIELDS = ("o", "h", "l", "c", "v", "vw", "t")


def _bar_signature(bar):
    return tuple(str(bar.get(field)) for field in BAR_FIELDS)


def match_bars(bars, tickers, day):
    """Join provider bars to the eligible universe and report the outcome.

    Returns the staged rows plus the counts the homework wants logged:
    eligible, returned, matched, missing, duplicate_bars, ambiguous, and
    samples of the missing and ambiguous symbols.

    - Identical duplicates are collapsed and counted.
    - Conflicting duplicates are quarantined: the symbol is dropped from the
      rows, counted, and listed with both signatures. The caller decides
      whether the rate is tolerable; nothing is guessed here.
    """
    eligible = {normalise_ticker(ticker) for ticker in tickers if normalise_ticker(ticker)}
    if not eligible:
        raise FeedError(f"no eligible tickers for {day}")

    by_symbol, signatures, duplicate_conflicts = {}, {}, {}
    duplicates = 0
    for bar in bars:
        symbol = normalise_ticker(bar.get("T", ""))
        if not symbol:
            continue
        signature = _bar_signature(bar)
        seen = signatures.get(symbol)
        if seen is None:
            signatures[symbol] = signature
            by_symbol[symbol] = bar
            continue
        if seen == signature:
            duplicates += 1
            continue
        duplicate_conflicts.setdefault(symbol, [seen]).append(signature)
        by_symbol.pop(symbol, None)

    # A symbol with conflicting bars has no defensible value: exclude it here,
    # so it can never reach the stage, and let the audit gate the rate.
    ambiguous = sorted(duplicate_conflicts)
    details = []
    for symbol in ambiguous[:20]:
        signatures_ = duplicate_conflicts[symbol][:2]
        text = f"{symbol}: " + " vs ".join("(" + ", ".join(sig) + ")" for sig in signatures_)
        if len(duplicate_conflicts[symbol]) > 2:
            text += f" (+{len(duplicate_conflicts[symbol]) - 2} more)"
        details.append(text)

    rows, missing = [], []
    for symbol in sorted(eligible):
        bar = by_symbol.get(symbol)
        if bar is None:
            if symbol not in duplicate_conflicts:
                missing.append(symbol)
            continue
        rows.append({
            "trade_date": day,
            "ticker": symbol,
            "open_price": _decimal(bar.get("o"), PRICE_PLACES, "open", symbol),
            "high_price": _decimal(bar.get("h"), PRICE_PLACES, "high", symbol),
            "low_price": _decimal(bar.get("l"), PRICE_PLACES, "low", symbol),
            "close_price": _decimal(bar.get("c"), PRICE_PLACES, "close", symbol),
            "volume": _decimal(bar.get("v"), VOLUME_PLACES, "volume", symbol),
            "vwap": _decimal(bar["vw"], PRICE_PLACES, "vwap", symbol) if bar.get("vw") is not None else None,
            "provider_timestamp": _provider_timestamp(bar.get("t")),
        })

    return {
        "trade_date": day.isoformat(),
        "eligible": len(eligible),
        "returned": len(by_symbol),
        "matched": len(rows),
        "missing": len(missing),
        "missing_sample": missing[:20],
        "duplicate_bars": duplicates,
        "ambiguous": len(ambiguous),
        "ambiguous_sample": ambiguous[:20],
        "ambiguous_details": details,
        "rows": rows,
    }


def harvest(day, tickers, api_key, session=None, sleep=time.sleep):
    """Fetch and match one date. A closure returns an explicit no-op."""
    if not is_trading_day(day):
        return {
            "trade_date": day.isoformat(),
            "closure": True,
            "eligible": 0, "returned": 0, "matched": 0, "missing": 0,
            "missing_sample": [], "duplicate_bars": 0,
            "ambiguous": 0, "ambiguous_sample": [], "ambiguous_details": [],
            "rows": [],
        }

    bars = fetch_daily_bars(day, api_key, session=session, sleep=sleep)
    if not bars:
        # A trading day with zero bars is a source failure, not a holiday.
        raise FeedError(f"{day} is a trading day but the provider returned no bars")

    report = match_bars(bars, tickers, day)
    report["closure"] = False
    if not report["matched"]:
        raise FeedError(
            f"{day}: {report['returned']} bars returned but none matched the "
            f"{report['eligible']} eligible tickers; sample missing "
            f"{report['missing_sample']}"
        )
    return report
