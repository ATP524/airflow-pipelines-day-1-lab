# Airflow boot camp, Day 1: A catalog you can replay

Capture the live DataExpert lesson catalog in Glue-backed Iceberg, compare consecutive UTC snapshots in Snowflake SQL, and embed only new or changed lessons. Airflow connects to Snowflake; it does not need AWS credentials.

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

Set these three variables to the assigned table in the database linked to `GLUE_ICEBERG_INT`:

```dotenv
GLUE_ICEBERG_DATABASE=DAY1_GLUE
GLUE_ICEBERG_SCHEMA=bootcamp
GLUE_ICEBERG_TABLE=lesson_snapshots_student
```

Use the exact database name (uppercase if created unquoted) and lowercase Glue schema and table names. If only the integration has been provisioned, ask the instructor to run [the Glue table setup SQL](sql/glue_snapshot_setup.sql). Your role needs warehouse and namespace access plus `SELECT` and `INSERT` on the target. Use one writer per assigned table. For an older snapshot table, the setup file shows how to add `content_json` before taking the next snapshot.

In your regular Snowflake workspace, run [the embedding setup SQL](sql/lesson_embeddings_setup.sql) to create the vector and batch tables and grant access to the Airflow role. Use a separate schema per student or team. Airflow runs each step directly in Snowflake; no native Snowflake tasks or queue are needed. Warehouse and Cortex usage can incur Snowflake charges. If you previously installed the native task graph, suspend it and let any active run finish before using this DAG.

Start Airflow with `astro dev start --docker`. If Astro is already running, use `astro dev restart` to reload `.env`. Open the Airflow URL printed by Astro, normally `http://localhost:8080`.

## 1. Capture the live catalog

Trigger `dataexpert_glue_iceberg_snapshots` with no run config. It fetches `GET https://www.dataexpert.io/api/v1/lesson` using your API key and saves the lessons, canonical JSON, and SHA-256 hashes in the assigned Iceberg table. It uses the run's UTC date. A rerun on the same date reuses the saved snapshot without calling the API again.

Run it again on the next UTC day. The endpoint only returns the current catalog, so it cannot backfill missed dates.

To check your API key, run `astro dev bash --scheduler`, then run `python -m dataexpert_day1.capture` at the container prompt. It prints lesson and program counts without writing a snapshot. If you see `401` or `403`, check your key and account access.

## 2. Publish analytics and embed lesson changes

Trigger `dataexpert_publish_analytics` with the later of the two UTC dates you want to compare:

```json
{"snapshot_date":"YYYY-MM-DD"}
```

[The audit SQL](sql/lesson_day_over_day.sql) joins the snapshots by lesson ID and counts added, removed, changed, and unchanged lessons. The task log shows counts and up to 25 affected lesson IDs with their before and after hashes. The audit checks for duplicate IDs and missing hashes after both snapshots are available.

The DAG has two branches. `publish_and_check` waits for the requested snapshot, then publishes native Snowflake analytics. The change branch waits for both the requested date and the previous UTC date, then runs three tasks in order:

1. `compare` runs [the audit SQL](sql/lesson_day_over_day.sql).
2. `process_changed_lessons` runs [the preparation SQL](sql/process_changed_lessons.sql) to stage the full set of new or changed lesson versions that still need vectors.
3. `create_lesson_vectors` runs [the vector SQL](sql/create_lesson_vectors.sql) to write Cortex embeddings and then clears the run's staging rows.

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

For the analytics exercises, publish consecutive dates in order. Read [the daily SQL](sql/program_daily.sql) to see how it reports programs that disappear, then compare it with [the cumulative SQL](sql/program_cumulative.sql), which retains program history.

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

## Local checks

With Python 3.12:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt duckdb numpy
PYTHONPATH=dags python -m unittest discover -s tests -v
```

The tests use mocked API responses and in-memory DuckDB, not live credentials. They do not replace a Snowflake, Glue, or Cortex smoke test.
