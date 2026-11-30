"""Airflow 3 TaskFlow DAG. Credentials are read at task runtime."""
import os
from datetime import date, timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from dataexpert_day1.capture import capture, read_capture
from dataexpert_day1.warehouse import connect, publish


@dag(
    dag_id="dataexpert_catalog_day1",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["bootcamp", "dataexpert", "iceberg"],
)
def dataexpert_catalog_day1():
    @task
    def resolve_input():
        run = get_current_context()["dag_run"]
        conf = run.conf or {}
        mode = conf.get("mode", "fixture")
        if mode not in {"fixture", "live"}:
            raise ValueError("mode must be fixture or live")
        if "snapshot_date" not in conf:
            raise ValueError("Set snapshot_date explicitly (YYYY-MM-DD UTC)")
        return {"mode": mode, "snapshot_date": date.fromisoformat(conf["snapshot_date"]).isoformat()}

    @task(retries=2, retry_delay=timedelta(seconds=30))
    def capture_catalog(spec):
        count = capture(spec["mode"], date.fromisoformat(spec["snapshot_date"]))
        print(f"Iceberg capture: {count} lessons for {spec['snapshot_date']}")
        return spec

    @task(retries=1, retry_delay=timedelta(seconds=15))
    def publish_and_check(spec):
        mode, day = spec["mode"], date.fromisoformat(spec["snapshot_date"])
        rows = read_capture(mode, day)
        if os.environ.get("DAY1_ICEBERG_ONLY") == "1":
            print(f"Iceberg-only mode: verified {len(rows)} captured lessons; Snowflake skipped")
            if not rows:
                raise ValueError("Empty Iceberg capture")
            return
        with connect() as conn:
            publish(conn, mode, day, rows)
        print(f"Published and checked {len(rows)} lessons for {day}")

    publish_and_check(capture_catalog(resolve_input()))


dataexpert_catalog_day1()
