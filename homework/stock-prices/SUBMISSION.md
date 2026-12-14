# Submission: daily stock prices from the published ticker universe

Homework: extend `dataexpert_stock_wap` so a successful ticker publish starts a
second DAG that fetches, audits, and publishes daily U.S. stock prices.

Status: implementation complete and unit-tested; live evidence for checks 1 and 2
is recorded below. Checks 3–6 are covered by automated tests, as the homework
permits.

## What is submitted

Mapped to the three bullets in the brief:

| Brief asks for | Where it is |
|---|---|
| The upstream DAG change | `dags/wap_day2/stock_wap_dag.py` (`publish` gains `outlets=[…]` and yields the event) and the shared asset in `dags/wap_day2/assets.py` |
| The new DAG | `dags/wap_day2/stock_prices_wap_dag.py` |
| Helpers | `dags/wap_day2/stock_prices_feed.py` (source), `stock_prices_audit.py` (rules), `stock_prices.py` (universe, staging, publish) |
| Price table DDL | `sql/stock_prices_wap_setup.sql` |
| Automated tests | `tests/test_stock_prices_wap.py` (41 tests, no live keys) |
| Submission note | this file: setup, closure rule, audit design and rationale, and the six checks |

The bundle also carries `dags/dataexpert_day1/__init__.py`, `env.py` and
`warehouse.py`: unmodified lab modules the DAGs reuse (the brief asks you to
reuse the lab's Snowflake connection, and `reload_env` is the `.env` hot-reload
callback). They are included only so the archive imports and tests standalone —
if you overlay this onto the lab repo, skip them; the lab's copies are identical.
No credentials are in them; both read from the environment.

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
| `tests/test_stock_prices_wap.py` | 44 offline tests |

Imports point one way only: source → rules → pipeline → orchestration. Nothing in
layers 1–3 imports Airflow.

## Setup

1. `.env`: `MASSIVE_API_KEY` (or `POLYGON_API_KEY`), `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY`, `STOCK_WAP_TABLE`, `GLUE_ICEBERG_DATABASE`,
   `SNOWFLAKE_*`. No credential appears in DAG code, run config, XCom, asset
   metadata, or logs.
2. Create the price table in the lab schema:
   `sql/stock_prices_wap_setup.sql` (see that file for precision rationale).
3. Start Airflow (`astro dev start`, or `astro dev start --standalone` for a
   Docker-free run), then unpause both DAGs. A `.env` edit needs no restart: every
   task re-reads it through `on_execute_callback: reload_env`. Restart only if a
   package changed.
4. Unpause both DAGs. `dataexpert_stock_prices_wap` is scheduled **on the asset**,
   not on a cron.

Local tests:

```sh
uv pip install --python .venv/bin/python pytest   # or: python -m ensurepip && pip install pytest
PYTHONPATH=dags python -m pytest -q tests/test_stock_prices_wap.py
```

Expected: `44 passed` (run with pytest 9.2.0 in the lab venv).

## Cross-DAG contract

`publish` is the only task with the outlet, so a failed write, audit, or publish
emits nothing — the guarantee is structural, not a remembered check.

Event payload: exactly three fields.

| Field | Meaning |
|---|---|
| `date` | Published ticker partition, `YYYY-MM-DD` |
| `target` | Glue `schema.table`, e.g. `<lab_schema>.stock_tickers_lab` |
| `snapshot_id` | Iceberg snapshot the partition is read from |

Consumer rules:

- **Every distinct date** in `triggering_asset_events` is processed; Airflow can
  group events into one run. Observed live: the run on 2026-12-13 consumed events
  for 2026-12-10 and 2026-12-11 and produced two independent stages and two audit
  results in one run.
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
- Trading day whose session has **not yet closed**: deferred, not fetched. The
  upstream DAG publishes at 00:00 UTC for the same date, hours before the open,
  and the provider refuses a request for a session that has not happened
  (HTTP 403). `write` skips the date with `"session not final yet"` until
  22:00 UTC (16:00 ET close plus publication time, both DST offsets).
  This line was added after the first scheduled midnight run hit that 403.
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
  require a 100% match; some eligible tickers have no bar. From the
  asset-triggered run:

  | Date | eligible | returned | matched | missing | duplicates | ambiguous |
  |---|---:|---:|---:|---:|---:|---:|
  | 2026-12-10 | 13,276 | 12,677 | 12,657 | 617 | 0 | 2 |
  | 2026-12-11 | 13,271 | 12,655 | 12,635 | 634 | 0 | 2 |

  `matched + missing + ambiguous = eligible` on both dates, so every eligible
  ticker is accounted for by exactly one outcome. `returned` is larger than
  `matched` because the provider also returns symbols the snapshot does not
  contain for that date (20 on 12-10, 20 on 12-11) — the brief's "Massive can
  return symbols outside your snapshot". They are simply not joined.
- The missing tickers are overwhelmingly warrants, units, rights and preferreds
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

The lab schema is used only by this DAG for the price tables, so a date
replacement cannot race another writer; `max_active_runs=1` covers the DAG's own
runs.

Three columns beyond the required set, all nullable or defaulted:

| Extra column | Why it exists |
|---|---|
| `provider_timestamp` | The provider's `t` (epoch ms) as `TIMESTAMP_NTZ`. Kept for debugging a bad bar; `trade_date` is never derived from it, so a timestamp on the wrong side of midnight cannot shift the partition |
| `vwap` | The provider's volume-weighted average; useful for sanity-checking a bar without re-fetching |
| `ingested_at` | `CURRENT_TIMESTAMP` default, so the row records when it was loaded. Deliberately **excluded** from the fingerprint, or every replay would look like a change |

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
`target=<lab_schema>.stock_tickers_lab`, `snapshot_id=6368881082075332268`
(the exact values are in each run's config and in the upstream asset event;
schema, account, role, warehouse and credentials are redacted here).

| # | Check | Evidence |
|---|---|---|
| 1 | Successful run from the asset | Asset-triggered run `asset_triggered__2026-12-13T04:49:37.494443+00:00_jtR6Jd0Q` (Run Type: Asset) started with no manual trigger after the ticker DAG published 2026-12-10. Airflow **grouped two dates into the single run** — 2026-12-10 (event date, snapshot `719075585496016500`) and 2026-12-11 (the earlier event) — and each was staged and audited independently: 12,657 and 12,635 rows, both `all_passed`. Earlier manual run `manual__2026-12-13T04:00:32+00:00` proved the same contract before the event path existed |
| 2 | Replay leaves identical rows and other dates unchanged | `manual__2026-12-13T04:00:32+00:00` and replay `manual__2026-12-13T04:17:15+00:00` with the fixture below produced the same result: `COUNT(*) = 12635`, `HASH_AGG(...) = -6428925421766120501` before and after (the replay rewrote the partition and produced the identical fingerprint); `SELECT COUNT(*) FROM STOCK_PRICES_PUBLISHED WHERE trade_date <> DATE '2026-12-11'` returned `0` at that point. The later asset-triggered run independently reproduced the same 12-11 fingerprint from a different input path (event metadata rather than run config), and wrote 2026-12-10 alongside it without altering the 12-11 rows |
| 3 | Failed audit does not publish | `test_publish_refuses_a_failed_audit` (publish raises before touching the table) and `test_a_changed_stage_after_audit_rolls_back` (a stage row changed after audit → verification mismatch → `ROLLBACK`, no `COMMIT`). The stage table is only dropped by a later run that recreates it, and `publish` never deletes it, so a blocking failure leaves it inspectable. The published partition is untouched because `publish` is the only writer and it rolls back |
| 4 | No event on upstream failure | `test_only_publish_declares_the_outlet` — `write` and `audit` declare no outlets, so only `publish` can emit; `test_the_event_is_yielded_only_after_the_storage_publish` — `publish` is a generator, and the `yield` follows `stock_wap.publish(...)`, so an exception in the Iceberg publish (or in `write`) means the event is never produced |
| 5 | Closed market vs source failure | `test_a_closure_is_a_no_op_without_a_request` (a weekend/listed holiday makes **no HTTP request** and returns `closure: true`; the DAG then skips that date) and `test_an_empty_trading_day_fails` (`FeedError`, before any staging, so nothing is written for that date). Log difference: `closure: true` versus a raised `FeedError` naming the date |
| 6 | Day-over-day pass and fail | `test_day_over_day_blocks_a_sharp_drop` (800 vs 1000 → floor 900 → blocks), `test_day_over_day_allows_a_small_drop` (950 → passes), plus the edge cases `test_day_over_day_skips_without_a_baseline` and `test_day_over_day_skips_a_tiny_baseline`. Fixture-based in an isolated schema, so the published data is unchanged by them |

### What I could only verify with fixtures

Checks 3–6 run as automated tests rather than live runs: inducing a live audit
failure would require either a bad provider response or editing the staged table
between tasks, and the homework explicitly allows an isolated target or an
automated test instead of corrupting the live ticker table.

## Clean-up when the evidence is collected

```sql
SHOW TABLES LIKE 'STOCK_PRICES_STAGE%' IN SCHEMA <lab_database>.<lab_schema>;
-- then, for each name it lists that you no longer need:
DROP TABLE IF EXISTS <lab_database>.<lab_schema>."STOCK_PRICES_STAGE_<name>";
```

Only the price DAG's own `STOCK_PRICES_STAGE_*` objects are dropped; the ticker
table, its history, and `STOCK_PRICES_PUBLISHED` are left alone. Stage tables are
transient by design, so leaving one behind costs storage but cannot affect a
publish — it is only replaced when the same run ID runs again.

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
