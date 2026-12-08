# Airflow boot camp, Day 1: A catalog you can replay

Capture the live DataExpert lesson catalog in Glue-backed Iceberg, compare consecutive UTC snapshots in Snowflake SQL, and embed only new or changed lessons. The Day 1 DAGs connect to Snowflake and don’t need AWS credentials. For the Day 2 Iceberg DAG, get your AWS keys from [DataExpert onboarding](https://www.dataexpert.io/onboarding?program_id=908) and follow the [AWS credential setup](dags/wap_day2/README.md#get-aws-credentials-for-the-iceberg-dag).

## Set up the lab

Install the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli) and start Docker. Copy the environment template without overwriting an existing `.env`:

```sh
cp -n .env.example .env
```

Open `.env` at the repo root and fill in the two credentials from [DataExpert onboarding](https://www.dataexpert.io/onboarding?program_id=908):

```dotenv
DATAEXPERT_API_KEY=your_dataexpert_api_key
SNOWFLAKE_PAT=your_snowflake_pat
```

The API key reads the lesson catalog. The PAT signs in to Snowflake. Keep both in `.env`, which is ignored by Git, and out of DAG run config.

Fill in `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER` (your login name), `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, and `SNOWFLAKE_ROLE`. Use your regular Snowflake workspace for the Snowflake database and schema; the lab uses it for temporary staging, embeddings, and analytics. An instructor-approved `SNOWFLAKE_PASSWORD` still works if the PAT is blank.

Set these three variables to your own table in the database linked to `GLUE_ICEBERG_INT`. Your Glue namespace is usually your Snowflake username in lowercase:

```dotenv
GLUE_ICEBERG_DATABASE=DAY1_GLUE
GLUE_ICEBERG_SCHEMA=your_username
GLUE_ICEBERG_TABLE=lesson_snapshots
```

Use the exact database name (uppercase if created unquoted) and lowercase Glue schema and table names. Before the first run, create the table: open [the Glue table setup SQL](sql/glue_snapshot_setup.sql) in a Snowflake worksheet, replace `your_username` with your Glue namespace, and run it. You own the table you create, so no grants are needed. Use one writer per assigned table. For an older snapshot table, the setup file shows how to add `content_json` before taking the next snapshot.

In your regular Snowflake workspace, run [the embedding setup SQL](sql/lesson_embeddings_setup.sql) to create the vector and batch tables and grant access to the Airflow role. Use a separate schema per student or team. Airflow runs each step directly in Snowflake; no native Snowflake tasks or queue are needed. Warehouse and Cortex usage can incur Snowflake charges. If you previously installed the native task graph, suspend it and let any active run finish before using this DAG.

Start Airflow with `astro dev start --docker`. If Astro is already running, use `astro dev restart` to reload `.env`. Open the Airflow URL printed by Astro, normally `http://localhost:8080`.

## 1. Capture the live catalog

Trigger `dataexpert_glue_iceberg_snapshots` with no run config. It fetches `GET https://www.dataexpert.io/api/v1/lesson` using your API key and saves the lessons, canonical JSON, and SHA-256 hashes in the assigned Iceberg table. It uses the run's UTC date. A rerun on the same date reuses the saved snapshot without calling the API again.

Run it again on the next UTC day. The endpoint only returns the current catalog, so it cannot backfill missed dates.

To check your API key, run `astro dev bash --scheduler`, then run `python -m dataexpert_day1.capture` at the container prompt. It prints lesson and program counts without writing a snapshot. If you see `401` or `403`, check your key and account access.

## 2. Publish analytics and embed lesson changes

> **Your first run will be marked failed, and that is expected.** The change branch needs snapshots from two consecutive UTC days. On your first capture day, `publish_and_check` succeeds, but `wait_for_glue_snapshots` waits 30 minutes for yesterday's snapshot and then times out, so Airflow marks the whole run failed. Capture again the next UTC day, then trigger this DAG for that date.

Trigger `dataexpert_publish_analytics` with the later of the two UTC dates you want to compare:

```json
{"snapshot_date":"YYYY-MM-DD"}
```

The queries are in [the DAG file](dags/dataexpert_publish_analytics.py), below the task definitions. `publish_and_check` waits for the requested snapshot, then publishes native Snowflake analytics. The change branch waits for both the requested date and the previous UTC date, then runs three tasks in order:

1. `compare` joins the snapshots by lesson ID and counts added, removed, changed, and unchanged lessons. It checks for duplicate IDs and missing hashes, and logs the counts and up to 25 affected lesson IDs with their before and after hashes.
2. `process_changed_lessons` stages all new or changed lesson versions that still need vectors.
3. `create_lesson_vectors` writes Cortex embeddings and clears the run's staging rows.

Lesson content stays in Snowflake between tasks. If vector creation fails, the batch remains available for a retry. On your first capture date, or after a missed day, analytics can still publish if their dates are in order. The change branch times out if the previous snapshot is missing, so the overall DAG run can fail even though publishing succeeded.

Unchanged and removed lessons do not generate embeddings. `LESSON_EMBEDDINGS` keeps versions by lesson ID, content hash, and model, so reruns reuse existing vectors. It is not a current-catalog index. Older snapshots without stored JSON can be compared by hash, but their content cannot be reconstructed for embedding.

The hash covers every field the endpoint returns for a lesson. JSON object key order does not affect it, but array order does. A hash tells you that the object changed, not which field changed.

## 3. Explore saved snapshots

These DAGs also read the assigned Glue table. They do not fetch the API again.

| DAG | Trigger config | Result |
|---|---|---|
| `dataexpert_lesson_capture_summary` | `{"snapshot_date":"YYYY-MM-DD"}` | Lesson and program counts and the ten largest programs. |
| `dataexpert_lesson_history` | `{"snapshot_date":"YYYY-MM-DD","lesson_id":123,"days":3}` | One lesson's hash and status across consecutive saved dates. `days` defaults to 3 and can be at most 31. |

### What each DAG waits for

| DAG | Required dates in the assigned Glue table |
|---|---|
| `dataexpert_publish_analytics`: publish branch | The requested date. The publisher still rejects gaps in the native Snowflake tables. |
| `dataexpert_publish_analytics`: change branch | The requested date and the previous UTC date. Vector creation also waits for the audit and preparation to succeed. |
| Capture summary | The requested date. |
| Lesson history | Every UTC date in the requested window, including the end date. |

The snapshot sensors (`wait_for_current_snapshot` and `wait_for_glue_snapshots`) check the assigned table once a minute for up to 30 minutes and release their worker slots between checks. Their logs name any missing dates. If a date was missed, waiting will not backfill it. The Glue table and embedding table must already be provisioned; missing-table or permission errors are not treated as missing dates.

The capture DAG declares the Glue snapshot asset as an output, and downstream tasks declare their table inputs and outputs for Airflow lineage. All DAGs are still manually triggered. The sensor checks actual table data, so a saved snapshot can satisfy the dependency regardless of which run wrote it.

For the analytics exercises, publish consecutive dates in order. In [the DAG file](dags/dataexpert_publish_analytics.py), read `PROGRAM_DAILY_SQL` to see how it reports programs that disappear, then compare it with `PROGRAM_CUMULATIVE_SQL`, which retains program history.

To verify that publishing is idempotent, save the results of this query, rerun a published date, and compare:

```sql
SELECT snapshot_date, COUNT(*) AS lesson_count,
       HASH_AGG(lesson_id, program_id, title) AS checksum
FROM lesson_daily
WHERE source_mode = 'live'
GROUP BY snapshot_date
ORDER BY snapshot_date;
```

The `source_mode` column remains in the native tables for compatibility. New runs always write `live` rows.

## 4. Generate the course-search DAG with Claude Code

The SQL in the [Day 2 Unstructured Data Lab](https://github.com/DataExpert-io/snowflake-unstructured-data-day-2-lab/blob/main/README.md) is the source for this exercise. You'll use Claude Code to turn those worksheet queries into an Airflow DAG. The generated Python stays local and isn't checked into Git.

1. Sign in to Claude Code and open it from the parent folder that contains both `airflow-bootcamp-day-1` and `unstructured-data-day-2`. If you cloned them separately, put them next to each other or give Claude the path to each checkout.
2. Run `sql/01_setup.sql` and `sql/02_ingest_procedures.sql` from the unstructured-data lab in your Snowflake workspace. Follow that lab's instructions to provision the API secret and external access integration. Don't paste your PAT or API key into Claude.
3. Give Claude this prompt:

   > Read `unstructured-data-day-2/README.md` and `unstructured-data-day-2/sql/01_setup.sql` through `07_cortex_search.sql`. In `airflow-bootcamp-day-1`, build an Airflow 3 TaskFlow DAG named `dataexpert_course_search_pipeline`. Put the DAG in `dags/dataexpert_course_search_pipeline.py`, its SQL and helpers in `dags/dataexpert_day2/`, and any tests in `tests/test_day2_pipeline.py`. Reuse `dataexpert_day1.warehouse.connect()` and the lab's Snowflake ingestion procedures. Orchestrate catalog and lesson ingestion, transcript chunking and slide parsing, corpus building and embedding, then Cortex Search creation or refresh. Keep SQL data in Snowflake and pass only small summaries through XCom. Use the lab queries as the source of truth. Start with a manual schedule and verify that Airflow can import the DAG. Don't run live Snowflake queries or modify the original lab.

4. Review the generated SQL and task dependencies. Start Astro, check that the DAG appears in Airflow, and trigger it manually with a small lesson limit. Slide parsing, embedding, and Cortex Search can incur Snowflake charges.

## Day 2: Write, audit, and publish stock tickers

Start with the [Day 2 WAP lab README](dags/wap_day2/README.md) for the setup and a side-by-side walkthrough of the Iceberg and native Snowflake DAGs. Then do the [daily stock prices homework](homework/stock-prices/README.md) to build a downstream WAP pipeline that starts after the ticker publish.

`dataexpert_stock_wap` runs daily without catchup. To try it, trigger it manually in Airflow. It fetches the Massive reference ticker feed for the run's UTC logical date.

Set `MASSIVE_API_KEY` (or `POLYGON_API_KEY`) and `STOCK_WAP_TABLE` (`database.table`) in the Airflow worker environment. Use a dedicated table in an existing Glue database. The DAG uses Glue in `us-west-2` and the fixed warehouse `s3://zachwilsonsorganization-522/`. The worker needs AWS credentials from the standard AWS credential chain and permission to create, read, and update the Glue table and access its S3 prefix. Restart Astro to install the dependency and load the configuration.

1. `write` replaces the run date's partition on a private Iceberg branch. Reads from `main` still see the published data.
2. `audit` runs one Snowflake query against the exact staged snapshot. It checks that the partition is nonempty, tickers are unique, US tickers use USD, and stock names and exchange codes meet the expected rules. If yesterday has published data, the new row count must be at least 95% of yesterday's. Set `GLUE_ICEBERG_DATABASE` to the exact name of the Snowflake database linked to Glue (for example, `DAY1_GLUE`). The Snowflake role needs `SELECT` on the linked ticker table. If the snapshot is not visible yet, wait for metadata refresh and retry the audit; publish stays blocked.
3. `publish` moves `main` to the audited snapshot and removes the audit branch in one commit. If `main` or the audit branch moved since staging, publish refuses to proceed.

A failed audit leaves `main` untouched and keeps the branch for inspection. To fetch again after fixing the input or resolving a conflict, start a new DAG run. A task retry reuses the original staged snapshot. Remove abandoned audit branches after inspection so they do not keep old snapshots alive.

To pre-create the stock table, run [the Iceberg table DDL](sql/stock_wap_setup.sql) in a Snowflake worksheet. `DAY1_GLUE` must be linked to a writable AWS Glue Iceberg REST catalog. Use an existing Glue namespace and match the quoted schema and table names to `STOCK_WAP_TABLE`. **Do this before the first run.** If you skip it, PyIceberg creates the table directly in Glue, your Snowflake role cannot see that table, and the audit fails with "does not exist or not authorized" even though `write` succeeded.

### Inspect the audit branch in Snowflake

Open [the stock WAP worksheet](sql/stock_wap_audit.sql) and point it at the Snowflake Iceberg table mapped to your `STOCK_WAP_TABLE` in Glue. Copy `branch`, `date`, `snapshot_id`, and `base_id` from the Airflow `write` task’s return value (XCom). The worksheet previews staged tickers, runs the audit checks against the exact snapshot, and compares the staged and published row counts.

Snowflake discovers external Iceberg refs on metadata refresh. Query by branch name with `AT (VERSION_REF => 'audit_...')` before publish or after a failed audit. Successful publish drops the branch, so use `AT (VERSION => <snapshot_id>)` afterward while the snapshot is still retained. See [Snowflake’s Iceberg time travel guide](https://docs.snowflake.com/en/user-guide/tables-iceberg-time-travel).

### Compare with native Snowflake WAP

Run [the native table setup](sql/stock_wap_native_setup.sql) in the regular database and schema configured by `SNOWFLAKE_DATABASE` and `SNOWFLAKE_SCHEMA`, not in `DAY1_GLUE`. The Airflow role needs `CREATE TABLE` on that schema and `SELECT`, `DELETE`, and `INSERT` on `STOCK_WAP_PUBLISHED`. Then manually trigger `dataexpert_stock_wap_snowflake`. It uses the same Massive feed and audit checks as `dataexpert_stock_wap`; it needs no AWS credentials. Give both runs the same UTC logical date to compare them.

| Step | Glue-backed Iceberg | Native Snowflake |
|---|---|---|
| Write | Stage the date on a run-specific Iceberg branch. | Load a run-specific transient table. Its name is in the `write` task’s XCom. |
| Audit | Query the staged snapshot ID and the original `main` snapshot ID. | Query the staging table and yesterday’s published partition; record a row fingerprint. |
| Publish | Advance `main` to the audited snapshot without rewriting rows. | Delete and insert just the run date in one transaction. Recheck the copied rows before committing. |

To see what readers can see before publish, compare counts for the run date in the staging table and `STOCK_WAP_PUBLISHED`. For Iceberg, use the [audit worksheet](sql/stock_wap_audit.sql). The native DAG retains the staging table for inspection whether publish succeeds or fails. Drop it when you’re done, and use a dedicated published table with this DAG as its only writer.

## Local checks

With Python 3.12:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt duckdb numpy
PYTHONPATH=dags python -m unittest discover -s tests -v
```

The tests use mocked API responses and in-memory DuckDB, not live credentials. They do not replace a Snowflake, Glue, or Cortex smoke test.
