# Submission: daily stock prices from the published ticker universe

Homework: extend `dataexpert_stock_wap` so a successful ticker publish starts a
second DAG that fetches, audits, and publishes daily U.S. stock prices.

Status: implementation complete and unit-tested; live evidence for checks 1 and 2
is recorded below. Checks 3–6 are covered by automated tests, as the homework
permits.

## What was built

| File | Role |
|---|---|
| `dags/wap_day2/assets.py` | Shared `Asset("dataexpert_stock_wap_tickers")` and the event payload builder |
| `dags/wap_day2/stock_wap_dag.py` | Producer: `publish` now declares the asset outlet and yields `{date, target, snapshot_id}` |
| `dags/wap_day2/stock_prices_feed.py` | Layer 1: grouped fetch, retries, closures, symbol matching |
| `dags/wap_day2/stock_prices_audit.py` | Layer 2: staging checks, day-over-day rule |
| `dags/wap_day2/stock_prices.py` | Layer 3: universe read at snapshot, staging, transactional publish |
| `dags/wap_day2/stock_prices_wap_dag.py` | Layer 4: asset scheduling, event resolution, task wiring |
| `sql/stock_prices_wap_setup.sql` | `STOCK_PRICES_PUBLISHED` DDL |
| `tests/test_stock_prices_wap.py` | 34 offline tests |

Imports point one way only: source → rules → pipeline → orchestration. Nothing in
layers 1–3 imports Airflow.

## Setup

1. `.env`: `MASSIVE_API_KEY` (or `POLYGON_API_KEY`), `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY`, `STOCK_WAP_TABLE`, `GLUE_ICEBERG_DATABASE`,
   `SNOWFLAKE_*`. No credential appears in DAG code, run config, XCom, asset
   metadata, or logs.
2. Create the price table in the lab schema:
   `sql/stock_prices_wap_setup.sql` (see that file for precision rationale).
3. `astro dev start`, then `astro dev restart` after any `.env` change.
4. Unpause both DAGs. `dataexpert_stock_prices_wap` is scheduled **on the asset**,
   not on a cron.

Local tests:

```sh
uv pip install --python .venv/bin/python pytest   # or: python -m ensurepip && pip install pytest
PYTHONPATH=dags python -m pytest -q tests/test_stock_prices_wap.py
```

Expected: `40 passed`.

## Cross-DAG contract

`publish` is the only task with the outlet, so a failed write, audit, or publish
emits nothing — the guarantee is structural, not a remembered check.

Event payload: exactly three fields.

| Field | Meaning |
|---|---|
| `date` | Published ticker partition, `YYYY-MM-DD` |
| `target` | Glue `schema.table`, e.g. `atp524.stock_tickers_lab` |
| `snapshot_id` | Iceberg snapshot the partition is read from |

Consumer rules:

- **Every distinct date** in `triggering_asset_events` is processed; Airflow can
  group events into one run.
- **Repeated events for a date: the most recent timestamp wins.**
- **Missing or malformed metadata fails the task**; nothing is guessed.
- **Manual replay requires `date`, `target`, and `snapshot_id`** in run config.
  There is no fallback to today or to the latest event.
- The universe is read with
  `AT (VERSION => <snapshot_id>)`, never from `main`, because a newer publish can
  replace the universe. If Snowflake has not refreshed to that snapshot, the task
  retries for 180 s and then fails naming the date and snapshot. It never falls
  back.

Event target is external input: `schema` and `table` are validated against a
plain-identifier pattern, quoted, and prefixed with `GLUE_ICEBERG_DATABASE`.

## Market calendar / closure rule

A date is a closure only if it is a weekend or listed in `MARKET_CLOSURES`
(documented NYSE full-day closures for 2025–2027) in `stock_prices_feed.py`.

- Recognised closure: explicit no-op for that date; other dates in the same run
  still process.
- Trading day with zero bars, or zero matched rows: **failure**, never a no-op.
  An unlisted holiday therefore surfaces as an error rather than silently
  publishing nothing. The list must be extended each year.

## Harvest

- One `GET /v2/aggs/grouped/locale/us/market/stocks/{date}?adjusted=true&include_otc=false`
  per date, not per symbol. The key travels in `Authorization: Bearer`.
- Eligible universe: distinct, non-blank tickers where `active = TRUE`,
  `market = 'stocks'`, `locale = 'us'`, and
  `LOWER(TRIM(currency_name)) IN ('usd', 'united states dollar')` at the event's
  snapshot and date. The second spelling is the BL-12 variant found in the lab
  data; filtering on `usd` alone silently drops rows.
- Matching: trim and uppercase both sides, punctuation preserved (`BRK.B` stays
  `BRK.B`). Identical duplicate bars for one symbol are collapsed and counted
  (`duplicate_bars`). Two bars for the same symbol with **different** values are
  quarantined: the symbol is dropped from the staged rows, counted (`ambiguous`),
  named with both signatures in the task log, and gated by the audit. Neither
  value can be preferred on evidence, so publishing either would corrupt the
  partition; failing the whole date would make an unfixable source defect
  permanently unpublishable. The 2026-12-11 feed returned two different bars for
  `TPC` ($97.59 vs $15.64, same timestamp) and for `BCPC`, so this is not
  hypothetical. Both symbols are excluded and named in the run.
- Logged counts: eligible, returned, matched, missing, duplicate bars, ambiguous
  symbols, plus 20-symbol samples of missing and ambiguous. The join does not
  require a 100% match; some eligible tickers have no bar. On 2026-12-11:
  13,271 eligible, 12,635 matched, 634 missing, 2 ambiguous, 0 identical
  duplicates — every eligible ticker is explained by exactly one of those.
- The 634 missing are overwhelmingly warrants, units, rights and preferreds
  (`AAC.WS`, `AACIW`, `AACPR`, `AIIA.U`, `ACAAW`): they exist in the published
  ticker universe but the grouped `/market/stocks` endpoint with
  `include_otc=false` does not return them. That is a documented scope limit of
  the source, not a join defect, and it is why a 100%-match rule would be wrong.
- Retries: 429/5xx with bounded exponential backoff (4 attempts). 401/403 and
  malformed payloads fail immediately.
- Staging: `CREATE OR REPLACE TRANSIENT TABLE STOCK_PRICES_STAGE_<run>_<date>`,
  one per run and date. A retry rebuilds its own candidate; published rows are
  untouched until publish.

## Audit design and rationale

| Check | Catches | On failure |
|---|---|---|
| nonempty | truncated or mis-filtered fetch | blocks |
| unique `(trade_date, ticker)` | duplicate bars after normalisation | blocks |
| positive prices | zero/negative placeholders, parse errors | blocks |
| OHLC consistency | crossed or mis-mapped fields | blocks |
| volume ≥ 0 | corrupted volume | blocks |
| `adjusted` is TRUE | a request that lost `adjusted=true` | blocks |
| snapshot = event snapshot | rows read from the wrong universe | blocks |
| trade_date = event date | partitions cross-wired in a multi-date run | blocks |
| day-over-day count | a partial fetch that still parses | blocks when a baseline exists |
| ambiguous symbols | the provider returning two different bars for one ticker | blocks above 0.5% of eligible |

Ambiguity allowance: a handful of excluded symbols keeps the partition
correct-but-partial and is stated in the run; a large share would silently gut
it. 0.5% of eligible (never less than one symbol) is the line between a source
quirk and a source fault — adjustable by one constant if the evidence changes.
The check reads the feed's counts, not SQL, because ambiguous rows never reach
the stage.

Day-over-day: the baseline is the most recent **published** date strictly before
the date being audited. Publish blocks when the staged count is below 90% of it.
Justification: the reference universe is stable between sessions (46,662–46,674
rows across 2026-12-10 to 2026-12-13 in the lab data, ~0.03% drift), so a 10% drop
is a fault rather than noise. The rule is skipped and says so when there is no
baseline, or when the baseline is under 100 rows where the ratio is meaningless.
In a multi-date run each date is compared against already-published data, not
against other staged dates.

A blocking failure keeps the stage table for inspection and prevents publish.
`publish` calls `require_passed(audit_result)`, so a task manually marked
successful returns `None` and fails there.

## Publish

`STOCK_PRICES_PUBLISHED` in the lab schema; grain one row per `(trade_date,
ticker)`; prices `NUMBER(18,6)` so fingerprints are stable, `volume
NUMBER(38,6)`, `ticker_snapshot_id NUMBER(38,0)` stored exactly.

Per date, one transaction: `DELETE` that date, `INSERT` the staged rows,
re-compute `COUNT(*)` and `HASH_AGG(...)` on the published table, compare with the
audit's values, then `COMMIT`; any mismatch or error `ROLLBACK`s and leaves the
previous partition in place. DDL stays outside the transaction. A changed stage
row after audit therefore cannot be published. `max_active_runs=1` keeps date
replacements from racing.

Replay comparison (business columns only; `ingested_at` excluded by design):

```sql
SELECT COUNT(*) AS row_count,
       COUNT(DISTINCT ticker) AS distinct_tickers,
       HASH_AGG(trade_date, ticker, open_price, high_price, low_price,
                close_price, volume, ticker_snapshot_id, adjusted) AS fingerprint
FROM STOCK_PRICES_PUBLISHED
WHERE trade_date = DATE '2026-12-11';
```

## Verification

Fixture used for the replay: `date=2026-12-11`,
`target=atp524.stock_tickers_lab`, `snapshot_id=6368881082075332268`.

| # | Check | Evidence |
|---|---|---|
| 1 | Successful run from the asset | Upstream event (2026-12-13 01:52:26) carries the three fields; price run `manual__2026-12-13T04:00:32+00:00` (manual replay of that event's values, because the event predated the DAG); `write` matched 12,635 of 13,271 eligible (634 missing, 2 ambiguous); `publish` rows 12,635, fingerprint `-6428925421766120501` |
| 2 | Replay leaves identical rows and other dates unchanged | `manual__2026-12-13T04:00:32+00:00` and replay `manual__2026-12-13T04:17:15+00:00` with the fixture below produced the same result: `COUNT(*) = 12635`, `HASH_AGG(...) = -6428925421766120501` before and after (the replay rewrote the partition and produced the identical fingerprint); `SELECT COUNT(*) FROM STOCK_PRICES_PUBLISHED WHERE trade_date <> DATE '2026-12-11'` returned `0` |
| 3 | Failed audit does not publish | `test_publish_refuses_a_failed_audit`, `test_a_changed_stage_after_audit_rolls_back` |
| 4 | No event on upstream failure | `test_only_publish_declares_the_outlet` asserts `write` and `audit` have no outlets; the outlet is on `publish`, which fails before its `yield` |
| 5 | Closed market vs source failure | `test_a_closure_is_a_no_op_without_a_request`, `test_an_empty_trading_day_fails` |
| 6 | Day-over-day pass and fail | `test_day_over_day_*` (pass, fail, no baseline, tiny baseline) |

### What I could only verify with fixtures

Checks 3–6 run as automated tests rather than live runs: inducing a live audit
failure would require either a bad provider response or editing the staged table
between tasks, and the homework explicitly allows an isolated target or an
automated test instead of corrupting the live ticker table.

## Known limitations

- `Asset` is unhashable in Airflow 3.1.5 (its `__hash__` includes the `extra`
  dict), so the DAG matches assets by `name`/`uri`; the tests use a hashable
  stand-in.
- Iceberg metadata can lag a few minutes behind a publish; `wait_for_snapshot`
  retries on 004580, fails fast on permission errors, and the `AT (VERSION => …)`
  read is authoritative.
- The Airflow UI rounds long snapshot IDs when it renders JSON (JavaScript
  numbers lose precision above 2^53). Take the exact value from the publish task
  log or the asset event over the API. A retry timeout flags IDs ending in zeros,
  which is the signature of a rounded value.
- The closure list is data, not a library: update it yearly. An unlisted closure
  fails loudly rather than being silently skipped.
- The provider can return symbols outside the snapshot and omit eligible ones;
  both are counted, not "fixed" by invention. On 2026-12-11 the 634 unmatched
  eligible tickers are warrants, units, rights and preferreds that the grouped
  stocks endpoint does not return.
- The published universe holds symbol variants that differ only by case or
  whitespace: `COUNT(DISTINCT "ticker")` is 13,273 but
  `COUNT(DISTINCT UPPER(TRIM("ticker")))` is 13,271 (0 blank rows). Normalisation
  therefore collapses two pairs, which is why the DAG reports 13,271 eligible.
  Collapsing them is correct for a per-symbol join; the duplicate spellings are a
  data-quality issue in the capture, logged as BL-14.
