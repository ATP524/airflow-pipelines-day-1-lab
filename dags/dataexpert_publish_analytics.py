"""Publish analytics and process lesson changes from saved Glue snapshots."""
import json
from datetime import date, timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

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
            publish(conn, day, rows)
        print(f"Published and checked {len(rows)} lessons for {day}")

    @task(show_return_value_in_logs=False, inlets=[LESSON_SNAPSHOTS])
    def compare(spec):
        day = date.fromisoformat(spec["snapshot_date"])
        with connect() as conn:
            result = day_over_day(conn, spec["target"], day)
        print(json.dumps(result, indent=2))

    @task(
        inlets=[LESSON_SNAPSHOTS, LESSON_EMBEDDINGS],
        outlets=[LESSON_EMBEDDING_BATCH],
    )
    def process_changed_lessons(spec):
        day = date.fromisoformat(spec["snapshot_date"])
        run_id = get_current_context()["run_id"]
        with connect() as conn:
            return prepare_changes(conn, spec["target"], day, run_id)

    @task(
        inlets=[LESSON_EMBEDDING_BATCH, LESSON_EMBEDDINGS],
        outlets=[LESSON_EMBEDDINGS],
    )
    def create_lesson_vectors(batch):
        with connect() as conn:
            return create_vectors(conn, batch)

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


dataexpert_publish_analytics()
