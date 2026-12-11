"""Publish analytics and process lesson changes from saved Glue snapshots."""
import json
from datetime import date, timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from dataexpert_day1.env import reload_env
from dataexpert_day1.glue_snapshots import read_snapshot
from dataexpert_day1.lesson_audit_sql import day_over_day
from dataexpert_day1.lesson_embeddings import create_vectors, prepare_changes
from dataexpert_day1.snapshot_dependencies import (
    ANALYTICS_TABLES,
    LESSON_EMBEDDING_BATCH,
    LESSON_EMBEDDINGS,
    LESSON_SNAPSHOTS,
    resolve_snapshot_input,
    wait_for_glue_snapshots,
)
from dataexpert_day1.warehouse import connect, publish


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"on_execute_callback": reload_env},  # re-read .env before each task
    tags=["bootcamp", "dataexpert", "iceberg"],
)
def dataexpert_publish_analytics():
    @task(
        retries=1,
        retry_delay=timedelta(seconds=15),
        inlets=[LESSON_SNAPSHOTS, *ANALYTICS_TABLES],
        outlets=ANALYTICS_TABLES,
    )
    def publish_and_check(spec):
        day = date.fromisoformat(spec["snapshot_date"])
        with connect() as conn:
            rows = read_snapshot(conn, spec["target"], day)
            publish(
                conn, day, rows,
                daily_sql=PROGRAM_DAILY_SQL,
                cumulative_sql=PROGRAM_CUMULATIVE_SQL,
            )
        print(f"Published and checked {len(rows)} lessons for {day}")

    @task(show_return_value_in_logs=False, inlets=[LESSON_SNAPSHOTS])
    def compare(spec):
        day = date.fromisoformat(spec["snapshot_date"])
        with connect() as conn:
            result = day_over_day(conn, spec["target"], day, sql=LESSON_DAY_OVER_DAY_SQL)
        print(json.dumps(result, indent=2))

    @task(
        inlets=[LESSON_SNAPSHOTS, LESSON_EMBEDDINGS],
        outlets=[LESSON_EMBEDDING_BATCH],
    )
    def process_changed_lessons(spec):
        day = date.fromisoformat(spec["snapshot_date"])
        run_id = get_current_context()["run_id"]
        with connect() as conn:
            return prepare_changes(conn, spec["target"], day, run_id, sql=PROCESS_CHANGED_LESSONS_SQL)

    @task(
        inlets=[LESSON_EMBEDDING_BATCH, LESSON_EMBEDDINGS],
        outlets=[LESSON_EMBEDDINGS],
    )
    def create_lesson_vectors(batch):
        with connect() as conn:
            return create_vectors(conn, batch, sql=CREATE_LESSON_VECTORS_SQL)

    spec = resolve_snapshot_input(window=2)
    current_snapshot = wait_for_glue_snapshots.override(task_id="wait_for_current_snapshot")(
        spec, current_only=True
    )
    current_snapshot >> publish_and_check(spec)

    both_snapshots = wait_for_glue_snapshots(spec)
    audit = compare(spec)
    batch = process_changed_lessons(spec)
    both_snapshots >> audit >> batch
    create_lesson_vectors(batch)


PROGRAM_DAILY_SQL = """
INSERT INTO program_daily
    (source_mode, snapshot_date, program_id, lesson_count, added_lessons, removed_lessons)
WITH today AS (
    SELECT program_id, lesson_id FROM lesson_daily
    WHERE source_mode = ? AND snapshot_date = ?
),
yesterday AS (
    SELECT program_id, lesson_id FROM lesson_daily
    WHERE source_mode = ? AND snapshot_date = ?
),
membership AS (
    SELECT COALESCE(t.program_id, y.program_id) AS program_id,
           t.lesson_id AS today_id, y.lesson_id AS yesterday_id
    FROM today t FULL OUTER JOIN yesterday y
      ON t.program_id = y.program_id AND t.lesson_id = y.lesson_id
)
SELECT ?, ?, program_id, COUNT(today_id),
       SUM(CASE WHEN yesterday_id IS NULL THEN 1 ELSE 0 END),
       SUM(CASE WHEN today_id IS NULL THEN 1 ELSE 0 END)
FROM membership
GROUP BY program_id
"""

PROGRAM_CUMULATIVE_SQL = """
INSERT INTO program_cumulative
    (source_mode, snapshot_date, program_id, lesson_count, first_seen, last_seen,
     days_present, lesson_days)
WITH today AS (
    SELECT program_id, lesson_count FROM program_daily
    WHERE source_mode = ? AND snapshot_date = ? AND lesson_count > 0
),
yesterday AS (
    SELECT program_id, first_seen, last_seen, days_present, lesson_days
    FROM program_cumulative
    WHERE source_mode = ? AND snapshot_date = ?
)
SELECT ?, ?, COALESCE(t.program_id, y.program_id), COALESCE(t.lesson_count, 0),
       COALESCE(y.first_seen, CAST(? AS DATE)),
       CASE WHEN t.program_id IS NOT NULL THEN CAST(? AS DATE) ELSE y.last_seen END,
       COALESCE(y.days_present, 0) + CASE WHEN t.program_id IS NULL THEN 0 ELSE 1 END,
       COALESCE(y.lesson_days, 0) + COALESCE(t.lesson_count, 0)
FROM today t FULL OUTER JOIN yesterday y ON t.program_id = y.program_id
"""

LESSON_DAY_OVER_DAY_SQL = """
-- The DAG supplies the assigned Iceberg table and binds the two UTC dates.
WITH dates AS (
    SELECT CAST(? AS DATE) AS previous_date, CAST(? AS DATE) AS current_date
),
previous_lessons AS (
    SELECT "lesson_id" AS lesson_id, "content_sha256" AS digest
    FROM {{snapshot_table}}
    WHERE "snapshot_date" = (SELECT previous_date FROM dates)
),
current_lessons AS (
    SELECT "lesson_id" AS lesson_id, "content_sha256" AS digest
    FROM {{snapshot_table}}
    WHERE "snapshot_date" = (SELECT current_date FROM dates)
),
previous_quality AS (
    SELECT COUNT(*) AS row_count, COUNT(DISTINCT lesson_id) AS unique_ids,
           COUNT(NULLIF(TRIM(digest), '')) AS hash_count
    FROM previous_lessons
),
current_quality AS (
    SELECT COUNT(*) AS row_count, COUNT(DISTINCT lesson_id) AS unique_ids,
           COUNT(NULLIF(TRIM(digest), '')) AS hash_count
    FROM current_lessons
),
changes AS (
    SELECT COALESCE(p.lesson_id, c.lesson_id) AS lesson_id,
           CASE
               WHEN p.lesson_id IS NULL THEN 'added'
               WHEN c.lesson_id IS NULL THEN 'removed'
               WHEN p.digest = c.digest THEN 'unchanged'
               ELSE 'changed'
           END AS status,
           p.digest AS previous_sha256,
           c.digest AS current_sha256
    FROM previous_lessons AS p
    FULL OUTER JOIN current_lessons AS c ON p.lesson_id = c.lesson_id
),
totals AS (
    SELECT COUNT(CASE WHEN status = 'added' THEN 1 END) AS added,
           COUNT(CASE WHEN status = 'removed' THEN 1 END) AS removed,
           COUNT(CASE WHEN status = 'changed' THEN 1 END) AS changed,
           COUNT(CASE WHEN status = 'unchanged' THEN 1 END) AS unchanged
    FROM changes
),
change_sample AS (
    SELECT lesson_id, status, previous_sha256, current_sha256
    FROM changes
    WHERE status <> 'unchanged'
    ORDER BY lesson_id
    LIMIT 25
)
SELECT p.row_count, p.unique_ids, p.hash_count,
       c.row_count, c.unique_ids, c.hash_count,
       t.added, t.removed, t.changed, t.unchanged,
       s.lesson_id, s.status, s.previous_sha256, s.current_sha256
FROM previous_quality AS p
CROSS JOIN current_quality AS c
CROSS JOIN totals AS t
LEFT JOIN change_sample AS s ON TRUE
ORDER BY s.lesson_id
"""

PROCESS_CHANGED_LESSONS_SQL = """
-- Bind the Airflow run ID, current date, previous date, and embedding model.
INSERT INTO LESSON_EMBEDDING_BATCH (run_id, lesson_id, content_sha256, content_json)
SELECT cfg.run_id, c."lesson_id", c."content_sha256", c."content_json"
FROM {{snapshot_table}} AS c
CROSS JOIN (
    SELECT CAST(? AS VARCHAR) AS run_id, CAST(? AS DATE) AS snapshot_date,
           CAST(? AS DATE) AS previous_date, CAST(? AS VARCHAR) AS model
) AS cfg
WHERE c."snapshot_date" = cfg.snapshot_date
  AND NOT EXISTS (
      SELECT 1 FROM {{snapshot_table}} AS p
      WHERE p."snapshot_date" = cfg.previous_date
        AND p."lesson_id" = c."lesson_id"
        AND p."content_sha256" = c."content_sha256"
  )
  AND NOT EXISTS (
      SELECT 1 FROM LESSON_EMBEDDINGS AS e
      WHERE e.lesson_id = c."lesson_id"
        AND e.content_sha256 = c."content_sha256"
        AND e.model = cfg.model
  )
"""

CREATE_LESSON_VECTORS_SQL = """
-- Bind the Airflow run ID. The DAG supplies the constant Cortex model name.
MERGE INTO LESSON_EMBEDDINGS AS target
USING (
    SELECT lesson_id, content_sha256, content_json
    FROM LESSON_EMBEDDING_BATCH
    WHERE run_id = ?
) AS src
ON target.lesson_id = src.lesson_id
   AND target.content_sha256 = src.content_sha256
   AND target.model = '{{model}}'
WHEN NOT MATCHED THEN INSERT (lesson_id, content_sha256, model, embedding)
VALUES (src.lesson_id, src.content_sha256, '{{model}}',
        AI_EMBED('{{model}}', src.content_json))
"""


dataexpert_publish_analytics()
