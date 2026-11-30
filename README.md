# Airflow boot camp, Day 1: A catalog you can replay

You’ll take a DataExpert lesson catalog, freeze it in Iceberg, and build two analytical tables in Snowflake. Then you’ll run the same date twice and check whether anything changed.

The example uses `GET https://www.dataexpert.io/api/v1/lesson`. The endpoint returns the current catalog visible to your key. A snapshot date is the UTC date you observed the catalog, not a lesson’s publication date. The synthetic fixtures give everyone the same three days to work with.

## Setup

Install the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli) and start Docker Desktop or another supported Docker engine. The lab already has a Dockerfile; you don’t need `astro dev init` or a host Airflow install.

From `airflow-bootcamp-day-1/`, run:

```sh
cp -n .env.example .env
astro dev start --docker
```

Open the Airflow URL printed by Astro, normally `http://localhost:8080`. The copied `.env` starts in **Iceberg-only mode**. You can run all three fixture dates without credentials, but the Snowflake gap check and SQL exercises require Snowflake mode.

For the full lab, set `DAY1_ICEBERG_ONLY=0` in `.env` and fill in the Snowflake account, user, warehouse, database, schema, and role. The role needs usage on the warehouse, database, and schema, plus permission to create tables in the schema. Use your own schema and don’t point two Airflow instances at the same lab tables. Set `SNOWFLAKE_PASSWORD` in the local `.env` to an instructor-approved password or [Snowflake programmatic access token](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens). The Python connector accepts a Snowflake PAT in its password field. Browser SSO is not the setup for this Docker lab. Keep `.env` private; it is excluded from Git and the Docker build context.

After changing `.env`, run `astro dev restart` to reload it. Use `astro dev stop` when you’re done. A Docker volume preserves the local Iceberg captures across stops and restarts. Don’t remove the volume if you still need to replay those captures.

## 1. Load three dated captures

In the Airflow UI, open `dataexpert_catalog_day1` and trigger it with this JSON:

```json
{"mode": "fixture", "snapshot_date": "2026-01-01"}
```

Wait for it to succeed. Try `2026-01-03` next and see which task fails. The capture exists, but the Snowflake publish refuses to skip January 2. Now run January 2, then rerun January 3. If you’re in Iceberg-only mode, there is no Snowflake gap check; run the three dates in order.

The first fixture contains four input rows, including an exact duplicate. The Iceberg capture has three distinct lessons. A conflicting duplicate would fail validation instead of picking a winner.

| Table | Grain within each source mode | Question it answers |
|---|---|---|
| Iceberg `lesson_capture` | Date + lesson | What did the catalog contain when we captured it? |
| Snowflake `lesson_daily` | Date + lesson | Which lessons were visible on a given day? |
| Snowflake `program_daily` | Date + program present today or yesterday | How many lessons are visible, and which memberships changed? |
| Snowflake `program_cumulative` | Date + program ever seen as of that date | How much history have we accumulated for this program? |
| Snowflake `snapshot_days` | Date | Which dates committed successfully? |

Each date gets a partition in a **local PyIceberg** table backed by a SQLite catalog and local files. The next task reads only that partition and sends its rows to Snowflake. Snowflake doesn’t query those local Iceberg files directly. This keeps cloud storage and catalog setup out of Day 1; keep the files on the same host as the Airflow tasks.

## 2. Read the daily and cumulative tables

Read `sql/program_daily.sql`. First predict what the full outer join will do for a program that disappears. Then run:

```sql
SELECT program_id, lesson_count, added_lessons, removed_lessons
FROM program_daily
WHERE source_mode = 'fixture' AND snapshot_date = '2026-01-02'
ORDER BY program_id;
```

Expect `(10, 2, 1, 1)`, `(20, 0, 0, 1)`, and `(30, 1, 1, 0)`. Program 10 still has two lessons, but it swapped one lesson for another. A before-and-after count couldn’t tell you that. Expand the SQL to return lesson IDs for the additions and removals.

Now read `sql/program_cumulative.sql`. It joins today’s active programs to yesterday’s state. A missing program keeps its history and contributes zero today. Find the program that disappears and comes back:

```sql
SELECT snapshot_date, program_id, lesson_count, first_seen, last_seen,
       days_present, lesson_days
FROM program_cumulative
WHERE source_mode = 'fixture' AND program_id = 20
ORDER BY snapshot_date;
```

Program 20 has one lesson on day 1, zero on day 2, and two on day 3. Its final `days_present` is **2** and its `lesson_days` is **3** (1 + 0 + 2). Neither metric counts distinct lessons across all time.

## 3. Prove a rerun is idempotent

Save the ordered results above and a checksum of the lesson facts:

```sql
SELECT snapshot_date, COUNT(*) AS rows, HASH_AGG(lesson_id, program_id, title) AS checksum
FROM lesson_daily
WHERE source_mode = 'fixture'
GROUP BY snapshot_date
ORDER BY snapshot_date;
```

Trigger January 2 again after January 3 has published. Compare the results. Every date should still have three lesson rows, every checksum should match, and neither the daily nor cumulative results should change. Explain what would happen if the pipeline used plain `INSERT` into the final tables each time.

On rerun, PyIceberg reuses the saved partition without calling the API. Snowflake deletes and rebuilds only that date and source mode within one transaction, then commits it after the checks pass. We can replay an older date because the input is frozen. To **correct** an old capture, use a separate workflow that rebuilds that date and every dependent date after it. Don’t delete a local capture to force a refresh.

## 4. Capture the live catalog

Sign in to [DataExpert onboarding](https://www.dataexpert.io/onboarding) and generate or copy your API key. If onboarding doesn’t show a key, ask the instructor to confirm API access. A DataExpert key and Snowflake credentials are separate.

Add `DATAEXPERT_API_KEY=...` to your local `.env`, then run `astro dev restart`. Don’t put the key in DAG config, source code, or screenshots.

To check the key before triggering the DAG, run `astro dev bash --scheduler`, then run `python -m dataexpert_day1.capture` at the container prompt. The preflight prints only counts. A `401` or `403` means you should verify the key or your account’s access. Type `exit` to return to your host shell.

Get the date with `date -u +%F`, then trigger `{"mode":"live","snapshot_date":"<today in UTC>"}`. Replaying a previously captured date works without another HTTP request. An uncaptured past date can’t be retrieved from the current-catalog endpoint. The `live` and `fixture` rows stay separate in both Iceberg and Snowflake. Live counts may differ across students because the catalog reflects the key’s access.

## Optional: write Iceberg from Snowflake into AWS Glue

The base lab uses a local PyIceberg catalog. If your instructor has provisioned AWS Glue and S3, follow the [Glue-backed Iceberg example](GLUE_ICEBERG.md) to have Snowflake commit the lesson rows instead.

## Optional local checks

You can run the tests outside Astro with Python 3.12:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt duckdb
PYTHONPATH=dags python -m unittest discover -s tests -v
```

These tests need neither credential. They exercise actual PyIceberg writes and the warehouse SQL logic in DuckDB. They do not replace a live Snowflake smoke test.
