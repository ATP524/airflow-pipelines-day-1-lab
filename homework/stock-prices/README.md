# Day 2 homework: Publish daily stock prices

Extend the Day 2 ticker pipeline so that a successful ticker publish starts a second Airflow DAG. The new DAG reads the published ticker universe for that run, fetches daily U.S. stock prices from Massive, and writes them to Snowflake. Readers should keep seeing the previous published data until the price audit passes.

The upstream DAG is [`dataexpert_stock_wap`](../../dags/wap_day2/stock_wap_dag.py), the Glue-backed Iceberg ticker DAG. The native Snowflake ticker DAG (`dataexpert_stock_wap_snowflake`) is a reference for how to stage, audit, and publish rows. It is not the upstream dependency for this homework.

```text
dataexpert_stock_wap
  write -> audit -> publish
                       |
                       | Airflow asset event: date, Glue target, snapshot ID
                       v
dataexpert_stock_prices_wap
  resolve_inputs -> write -> audit -> publish
```

## Before you start

1. Follow the [Day 2 lab setup](../../dags/wap_day2/README.md#set-up-the-two-targets). Run the upstream Iceberg DAG successfully for a historical U.S. trading date covered by your Massive plan. Use a date for which the final bars are already available. Check the actual `date` in the upstream `publish` task's XCom.
2. Use your assigned Glue ticker table and the linked Snowflake database configured by `GLUE_ICEBERG_DATABASE`. Your Airflow role needs `SELECT` and database/schema access for the linked ticker table. Use the regular `SNOWFLAKE_DATABASE` and `SNOWFLAKE_SCHEMA` for the price tables, not the Glue-linked database. Use a dedicated lab schema or target, with the price DAG as its only writer.
3. Reuse `MASSIVE_API_KEY` (or `POLYGON_API_KEY`) and the lab's Snowflake connection. Keep credentials in the local `.env`. Run `astro dev restart` if you change it. Do not put credentials in run config, XCom, asset metadata, or logs.

## 1. Augment the ticker DAG

Define a shared Airflow 3 `Asset` and declare it as an outlet of the upstream `publish` task only. After the Iceberg publish succeeds, attach these fields to the asset event:

| Field | Source |
|---|---|
| `date` | The ticker partition date (`YYYY-MM-DD`) returned by `publish` |
| `target` | The published Glue `database.table` |
| `snapshot_id` | The Iceberg snapshot ID returned by `publish` |

Keep the existing ticker audit and publish behavior. An upstream write, failed audit, or failed publish must not emit a new event. Use the [Airflow asset scheduling guide](https://airflow.apache.org/docs/apache-airflow/3.1.0/authoring-and-scheduling/asset-scheduling.html) for examples of task outlets and event metadata.

Schedule `dataexpert_stock_prices_wap` on that asset instead of a separate cron. Read `triggering_asset_events` for the run. The downstream run can start on a different day from the ticker run, so use the event's `date`, not the downstream run's `ds`, logical date, or wall clock. Require valid metadata for the configured source. Airflow can group multiple events into one run: account for every distinct date and, for repeated events for a date, use the most recent event for that date. If you add a manual replay path, require an explicit date, target, and snapshot ID; never fall back to today or to the latest asset event. For the main walkthrough, replay by rerunning the upstream DAG so you also test the handoff.

Read the linked ticker table at the event's exact snapshot, using `AT (VERSION => <snapshot_id>)` as shown in the [lab worksheet](../../sql/stock_wap_audit.sql), and filter `"date"` to the event date. If Snowflake hasn't refreshed to that snapshot yet, retry with a bound or fail with the date and snapshot ID in the error. Do not fall back to `main`: a newer upstream publish could have changed the universe. An empty eligible universe should fail with a diagnostic.

## 2. Write a price candidate

From the selected ticker partition, use the distinct nonblank tickers where `"active" = TRUE`, `"market" = 'stocks'`, `"locale" = 'us'`, and `"currency_name" = 'usd'` (normalize textual filters as needed). Match symbols consistently: trim and uppercase both sides while preserving punctuation, and don't silently drop duplicate price bars after normalization.

Fetch [Massive's Daily Market Summary](https://massive.com/docs/rest/stocks/aggregates/daily-market-summary) once per processed trading date on a normal successful attempt, not once per symbol:

```text
GET https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/{date}?adjusted=true&include_otc=false
```

Use the event date directly in the request. Join the returned bars to the eligible ticker universe and stage the matches. Some eligible tickers won't have a bar, and Massive can return symbols outside your snapshot. Log the eligible, returned, matched, and missing counts and a small sample of missing symbols. Do not invent bars or require a 100% match. Keep downloaded and staged rows out of XCom; pass small identifiers, dates, counts, and audit results.

| Published field | Source or type |
|---|---|
| `trade_date` | Event date, Snowflake `DATE` |
| `ticker` | Massive `T`, matched to the published ticker universe |
| `open_price`, `high_price`, `low_price`, `close_price` | Massive `o`, `h`, `l`, `c`; fixed-point numbers with documented precision and scale |
| `volume` | Massive `v`; use a numeric type that can represent fractional values |
| `ticker_snapshot_id` | Event snapshot ID, stored exactly |
| `adjusted` | `TRUE`, reflecting the request |

The grain is one row per `(trade_date, ticker)`. Keep the raw provider timestamp, VWAP, or ingestion time if useful, but don't infer `trade_date` from a UTC timestamp cast. Document any extra columns.

Use explicit HTTP timeouts and bounded retries for transient failures such as `429` or `5xx`. Fail on authentication errors and invalid response data. Use an exchange calendar or another documented source to distinguish known market closures (including holidays) from an unexpected empty response. A recognized closure should be an explicit no-op for that date, even if the same Airflow run also has trading dates to process. An empty response or zero matches on an expected trading date fails. Neither case may erase published rows.

Write into run-specific transient staging in Snowflake, isolated by date if a run processes several dates. Use safe, validated object names and bound values. The write task may replace its own staged candidate on retry, but it may not change the published price table.

## 3. Audit the staged candidate

Design and implement a set of reasonable quality checks against the staged prices in Snowflake. For each check, explain what problem it catches, why the rule fits this dataset, and what happens when it fails.

Include a day-over-day row-count check that compares each staged trading date with a baseline from published prices. Choose and justify the baseline and the rule for when a change should block publish. Explain how the check behaves when the baseline is unavailable or a run processes multiple dates.

Log enough detail to explain the audit decision. A blocking failure must leave the staged candidate available for inspection and prevent it from publishing. A passing audit must give `publish` enough information to verify that it is committing the same rows the audit approved.

## 4. Publish atomically

Create a separate native Snowflake target named `STOCK_PRICES_PUBLISHED` in your lab schema. Let `publish` consume the audit result so it can't run on a failed audit or an audit that was manually marked successful without producing a result.

For each audited trading date, use one Snowflake transaction to replace only that date. Verify the copied rows against the audit's count and fingerprint before committing. If verification or any write fails, roll back. Do DDL outside the transaction because Snowflake DDL can commit it. See the [native ticker WAP implementation](../../dags/wap_day2/stock_wap_native.py) for the transaction pattern.

Set `max_active_runs=1` on the price DAG and keep date replacements for the same target from racing. Rerunning the same date with identical input must leave the same published rows and must not duplicate keys or change another date. Successful reruns may replace a date if the source data has changed. Once you've collected your evidence, drop only your own staging objects that you no longer need.

## Verify your work

Start from the Airflow UI. Resolve any DAG import errors and unpause both DAGs. Use a completed trading session supported by your account for the successful run. If triggering the upstream DAG manually, set or verify its logical date; the existing ticker DAG reads `ds`, not a custom date field in run config.

1. **Successful run.** Trigger the ticker DAG and let it publish. Confirm the price DAG starts from the asset event, reads that event's date and snapshot, and publishes a nonempty partition. Save the two run IDs and the audit results.
2. **Replay.** Repeat the same date using identical fixture input or a stable source response. Compare counts and fingerprints before and after. Also show that a different date, if seeded or published for the test, stays unchanged.
3. **Failed audit.** In an isolated lab target or an automated test, create a repeatable input that violates one of your checks. Confirm price publish does not commit, the stage remains inspectable, and the published partition's count and fingerprint are unchanged. Do not corrupt the live ticker table to induce a failure.
4. **No event on upstream failure.** Show that an upstream audit or publish failure produces no new ticker asset event. A task-graph assertion plus a mocked failure test is acceptable.
5. **Closed market and source failure.** Test a known market closure and an unexpectedly empty trading-day response. Show how they differ in the task logs or test assertions and that neither changes the target.
6. **Day-over-day counts.** With fixtures or in an isolated schema, show a case that passes your rule and one that fails without changing the published data. Test the edge cases that matter for your baseline and explain why you chose them.

For the replay and failure checks, run this in your price schema before and after the test. Replace the example date with yours.

```sql
SELECT COUNT(*) AS row_count,
       COUNT(DISTINCT ticker) AS distinct_tickers,
       HASH_AGG(trade_date, ticker, open_price, high_price, low_price,
                close_price, volume, ticker_snapshot_id, adjusted) AS fingerprint
FROM STOCK_PRICES_PUBLISHED
WHERE trade_date = DATE '2026-01-02';
```

Write automated tests with fixtures or mocks; they should not require live keys. Cover the asset/date handoff (including grouped events), symbol matching and mapping, empty responses, an audit rejection, the day-over-day scenarios in check 6, and the publish rollback path. Use a mocked publish or a transaction-capable test to show that a staged row change after audit prevents commit. With your local Python 3.12 lab environment activated, run:

```sh
PYTHONPATH=dags python -m pytest -q tests/test_stock_prices_wap.py
```

Install `pytest` in the local environment if needed. Use the Astro Airflow UI to check live imports and scheduling; unit tests alone cannot show that Snowflake can read the linked Iceberg snapshot.

## What to submit

- The upstream DAG change, the new DAG (suggested path `dags/wap_day2/stock_prices_wap_dag.py`), and any helpers.
- Price table DDL (suggested path `sql/stock_prices_wap_setup.sql`) and the automated tests.
- A short README or submission note with setup steps, your market calendar or closure rule, your audit design and rationale, and enough run IDs, screenshots, logs, test results, or SQL results to verify the six checks above. Redact credentials and private account details. Note any checks you could only run with fixtures and why.

| Area | Points | What earns credit |
|---|---:|---|
| Cross-DAG dependency | 25 | Successful ticker publish emits the asset event; the consumer uses its date and exact snapshot and handles grouped events. |
| Price harvest and staging | 20 | One grouped U.S. price fetch per date on a normal attempt, correct ticker matching and field mapping, isolated staging, and explicit handling of closures and source failures. |
| Audit | 20 | Well-justified checks on staged data (10 points), a defensible day-over-day row-count check (8 points), and useful diagnostics (2 points). |
| Publish and replay | 25 | Atomic date-scoped replacement, rollback on a mismatch, and evidence of an idempotent replay with unchanged out-of-scope data. |
| Tests and run notes | 10 | Reproducible tests, setup instructions, and evidence that explains what happened. |
