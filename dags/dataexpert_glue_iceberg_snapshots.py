"""Capture live lessons directly into AWS Glue-backed Iceberg via Snowflake."""
from datetime import date, timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from dataexpert_day1.env import reload_env
from dataexpert_day1.glue_snapshots import publish_snapshot, snapshot_target
from dataexpert_day1.snapshot_dependencies import LESSON_SNAPSHOTS
from dataexpert_day1.warehouse import connect

## decorators to make it cleaner; DAG is a way to describe a pipeline of tasks in airflow. The @dag decorator is used to define a DAG, and the @task decorator is used to define tasks within the DAG.
## describe the task and then call it; all this together builds the pipeline definition.
@dag(
    schedule='@daily',
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"on_execute_callback": reload_env},  # re-read .env before each task
    tags=["bootcamp", "dataexpert", "iceberg", "glue"],
)
## function to capture live lessons directly into AWS Glue-backed Iceberg via Snowflake
def dataexpert_glue_iceberg_snapshots():
    @task(retries=1, retry_delay=timedelta(seconds=30), outlets=[LESSON_SNAPSHOTS])
    def capture_to_glue():
        target = snapshot_target()
        day = date.fromisoformat(get_current_context()["ds"])
        with connect() as conn:
            return publish_snapshot(conn, target, day)

    capture_to_glue()


dataexpert_glue_iceberg_snapshots()
