"""Optional DAGs for inspecting saved lesson snapshots."""
import json
from datetime import date

import pendulum
from airflow.sdk import dag, task

from dataexpert_day1.env import reload_env
from dataexpert_day1.lesson_audit import capture_summary, lesson_history
from dataexpert_day1.snapshot_dependencies import (
    LESSON_SNAPSHOTS,
    resolve_snapshot_input,
    wait_for_glue_snapshots,
)
from dataexpert_day1.warehouse import connect

DAG_OPTIONS = {
    "schedule": None,
    "start_date": pendulum.datetime(2026, 1, 1, tz="UTC"),
    "catchup": False,
    "default_args": {"on_execute_callback": reload_env},  # re-read .env before each task
    "tags": ["bootcamp", "dataexpert", "iceberg"],
}


def report(result):
    print(json.dumps(result, indent=2))
    return result


@dag(**DAG_OPTIONS)
def dataexpert_lesson_capture_summary():
    @task(show_return_value_in_logs=False, inlets=[LESSON_SNAPSHOTS])
    def summarize(spec):
        with connect() as conn:
            return report(capture_summary(conn, spec["target"], date.fromisoformat(spec["snapshot_date"])))

    spec = resolve_snapshot_input()
    wait_for_glue_snapshots(spec) >> summarize(spec)


@dag(**DAG_OPTIONS)
def dataexpert_lesson_history():
    @task(show_return_value_in_logs=False, inlets=[LESSON_SNAPSHOTS])
    def trace(spec):
        with connect() as conn:
            return report(lesson_history(
                conn, spec["target"], date.fromisoformat(spec["snapshot_date"]),
                spec["lesson_id"], len(spec["dates"]),
            ))

    spec = resolve_snapshot_input(history=True)
    wait_for_glue_snapshots(spec) >> trace(spec)


dataexpert_lesson_capture_summary()
dataexpert_lesson_history()
