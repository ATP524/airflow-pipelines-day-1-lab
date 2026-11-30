"""Capture live lessons directly into AWS Glue-backed Iceberg via Snowflake."""
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.sdk import dag, get_current_context, task

from dataexpert_day1.glue_snapshots import publish_snapshot, snapshot_target
from dataexpert_day1.snapshot_dependencies import LESSON_SNAPSHOTS
from dataexpert_day1.warehouse import connect


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["bootcamp", "dataexpert", "iceberg", "glue"],
)
def dataexpert_glue_iceberg_snapshots():
    @task(retries=1, retry_delay=timedelta(seconds=30), outlets=[LESSON_SNAPSHOTS])
    def capture_to_glue():
        target = snapshot_target()
        run = get_current_context()["dag_run"]
        day = (run.start_date or datetime.now(timezone.utc)).astimezone(timezone.utc).date()
        with connect() as conn:
            return publish_snapshot(conn, target, day)

    capture_to_glue()


dataexpert_glue_iceberg_snapshots()
