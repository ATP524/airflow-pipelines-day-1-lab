# Day 2: Write, audit, and publish stock tickers

Run the same stock ticker pipeline two ways: stage an Iceberg snapshot in Glue, or stage rows in a native Snowflake table. Both DAGs fetch the Massive reference ticker feed for the Airflow run’s UTC logical date and use the same Snowflake audit checks. The difference is what gets published: an Iceberg snapshot pointer or a set of rows.

| Task | Glue-backed Iceberg | Native Snowflake |
|---|---|---|
| `write` | PyIceberg stages the date on a run-specific branch. | Snowflake loads a run-specific transient table. |
| `audit` | Snowflake queries the staged snapshot ID and compares its count with yesterday’s rows from the original `main` snapshot. | Snowflake queries the staging table and yesterday’s published rows, then records a fingerprint of the staged rows. |
| `publish` | PyIceberg advances `main` to the audited snapshot and removes the branch. It refuses if either branch head changed. | Snowflake replaces only the run date in one transaction. It rechecks the copied rows and rolls back if they don’t match the audit. |

## Module layout (call order)

Read the files top to bottom; imports only point down this table, never sideways between two files in the same row.

| Layer | File | Owns | Imports |
|---|---|---|---|
| 1. Source | [`stock_wap_feed.py`](stock_wap_feed.py) | `fetch_tickers()`, `FIELDS`, paging over the Massive API | `os`, `requests` |
| 2. Rules | [`stock_wap_audit.py`](stock_wap_audit.py) | `CHECKS_SQL`, `audit()`, `require_audit_pass()`. The SQL that decides pass or fail | standard library only |
| 3. Pipeline | [`stock_wap.py`](stock_wap.py) | `dedupe_and_clean()`, `stage()`, `publish()` for Glue-backed Iceberg | `pyiceberg`, `pyarrow`, layers 1–2 |
| 3. Pipeline | [`stock_wap_native.py`](stock_wap_native.py) | `write()`, `audit()`, `publish()` for native Snowflake tables | layers 1–2 |
| 4. Orchestration | [`stock_wap_dag.py`](stock_wap_dag.py), [`stock_wap_native_dag.py`](stock_wap_native_dag.py) | `@dag` and `@task` wiring: order, retries, XCom pass-through | `airflow.sdk`, layer 3 |

One deliberate exception: `dedupe_and_clean()` lives in layer 3 `stock_wap.py` (line 49), and `stock_wap_native.py` imports it from there so both DAGs clean rows identically. That means the native pipeline also imports `pyiceberg` and `pyarrow`. Fine while both DAGs run in the same environment; move the function to `stock_wap_feed.py` if the native DAG ever needs to run without them.

## Set up the two targets

Use the [Day 1 Astro and Snowflake setup](../../README.md#set-up-the-lab). Set `MASSIVE_API_KEY` (or `POLYGON_API_KEY`) in `.env`. Use dedicated lab targets so nothing else writes to them.

- **Iceberg:** Set `STOCK_WAP_TABLE` to your Glue `database.table`. The DAG uses Glue in `us-west-2` and `s3://zachwilsonsorganization-522/iceberg-warehouse/` as its warehouse. The Airflow worker needs AWS credentials and access to the Glue table and S3 prefix. Set `GLUE_ICEBERG_DATABASE` to the exact name of the linked Snowflake database (`DAY1_GLUE` in the examples). The Snowflake role needs `SELECT` on the linked table and access to its database and schema. **Create the table with the [Snowflake Iceberg DDL](../../sql/stock_wap_setup.sql) before the first run.** If PyIceberg creates it directly in Glue instead, your Snowflake role cannot see it, and the audit fails with "does not exist or not authorized".
- **Native Snowflake:** Run [the native setup SQL](../../sql/stock_wap_native_setup.sql) in the regular Snowflake database and schema configured by `SNOWFLAKE_DATABASE` and `SNOWFLAKE_SCHEMA`, **not** in `DAY1_GLUE`. The Airflow role needs `CREATE TABLE` on the schema and `SELECT`, `INSERT`, and `DELETE` on `STOCK_WAP_PUBLISHED`. No AWS credentials are needed for this DAG.

### Get AWS credentials for the Iceberg DAG

Sign in to [DataExpert onboarding](https://www.dataexpert.io/onboarding?program_id=908) and get your AWS credentials for the lab. In the local `.env` at the root of the Airflow project, set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. If onboarding also gives you a session token, set `AWS_SESSION_TOKEN`; otherwise leave it blank. The Iceberg DAG uses these credentials to access Glue and S3. The native Snowflake DAG does not need them.

Keep the credentials in your local `.env`, which Git ignores. Don’t paste them into DAG run config or commit them.

Restart Astro after editing `.env`. In Airflow, use [`dataexpert_stock_wap`](stock_wap_dag.py) for Iceberg and [`dataexpert_stock_wap_snowflake`](stock_wap_native_dag.py) for native Snowflake. The Iceberg DAG is scheduled daily without catchup; the native DAG is manual. Use the same UTC logical date for both runs.

## Observe what readers see

1. **Before you trigger either DAG**, record the published row count for the chosen date. In the native workspace, use the query below. For Iceberg, query the linked table without an `AT` clause to read `main`. A new Iceberg table may not exist yet.
2. After `write` succeeds, open its return value (XCom). For Iceberg, copy `branch`, `snapshot_id`, `base_id`, and `date` into the [audit worksheet](../../sql/stock_wap_audit.sql). For native Snowflake, copy `stage` and `date` and run the query below. The tasks run in sequence without a manual approval gate, so an Iceberg branch may already be gone by the time you open the worksheet. In that case, use the snapshot-ID examples while that snapshot is retained. If Snowflake can’t see the snapshot yet, wait for metadata refresh.
3. After `publish` succeeds, query the published tables again. **An Iceberg table can show 0 rows (or the old rows) for a few minutes after publish**, until Snowflake refreshes its metadata; the publish did not fail. To see the published rows immediately, query `AT (VERSION => <snapshot_id>)` with the `snapshot_id` from the `publish` XCom. Compare the before and after counts with the audit results. If an audit fails, Airflow skips `publish`, so the previous published partition stays in place. Failed Iceberg audits retain the branch; the native DAG retains its staging table whether it passes or fails.

Replace `STOCK_WAP_STAGE_REPLACE_ME` with the native `write` task’s `stage` value and use its `date`. Run just the `published` half for the baseline before starting the DAG.

```sql
SELECT 'staged' AS source, COUNT(*) AS ticker_rows
FROM STOCK_WAP_STAGE_REPLACE_ME
WHERE "date" = DATE '2026-01-02'
UNION ALL
SELECT 'published', COUNT(*)
FROM STOCK_WAP_PUBLISHED
WHERE "date" = DATE '2026-01-02';
```

Both audits check for nonempty data, unique nonblank tickers, USD for US tickers, and the expected names and exchange codes. If yesterday has published rows, today’s staging count must be at least 95% of yesterday’s. This count check doesn’t apply when there’s no previous-day data.

When you’re done, drop the native staging table. Remove abandoned Iceberg audit branches after inspection so they don’t keep old snapshots alive.

## Homework

In the [daily stock prices homework](../../homework/stock-prices/README.md), extend the Iceberg ticker DAG so its publish task starts a second DAG that fetches, audits, and publishes daily prices.
