"""Daily write-audit-publish exercise for the Massive reference ticker feed."""
from datetime import date, timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from dataexpert_day1.env import reload_env


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
        "on_execute_callback": reload_env,  # re-read .env before each task; no Astro restart needed
    },
    tags=["bootcamp", "day2", "iceberg", "wap_day2"],
)
def dataexpert_stock_wap():
    @task
    def write():
        from wap_day2 import stock_wap

        context = get_current_context()
        catalog, target = stock_wap.catalog_and_target()
        return stock_wap.stage(catalog, target, date.fromisoformat(context["ds"]), context["run_id"])

    @task
    def audit(candidate):
        from dataexpert_day1.warehouse import connect
        from wap_day2 import stock_wap_audit

        with connect() as conn:
            return stock_wap_audit.audit(conn, candidate)

    @task
    def publish(candidate):
        if candidate is None:
            raise ValueError("No staged snapshot for this DAG run; rerun write before publishing.")

        from wap_day2 import stock_wap

        catalog, _ = stock_wap.catalog_and_target()
        return stock_wap.publish(catalog.load_table(candidate["target"]), candidate)

    candidate = write()
    # An audit manually marked successful has no return value to pass to publish.
    audit(candidate) >> publish(candidate)


dataexpert_stock_wap()
