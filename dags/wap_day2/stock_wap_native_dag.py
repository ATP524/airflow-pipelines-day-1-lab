"""Day 2 stock WAP using native Snowflake tables."""
from datetime import date

from airflow.sdk import dag, get_current_context, task

from dataexpert_day1.env import reload_env


@dag(
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"on_execute_callback": reload_env},  # re-read .env before each task
    tags=["bootcamp", "day2", "snowflake", "wap_day2"],
)
def dataexpert_stock_wap_snowflake():
    @task
    def write():
        from dataexpert_day1.warehouse import connect
        from wap_day2 import stock_wap_native

        context = get_current_context()
        with connect() as conn:
            return stock_wap_native.write(conn, date.fromisoformat(context["ds"]), context["run_id"])

    @task
    def audit(candidate):
        from dataexpert_day1.warehouse import connect
        from wap_day2 import stock_wap_native

        with connect() as conn:
            return stock_wap_native.audit(conn, candidate)

    @task
    def publish(audited):
        from dataexpert_day1.warehouse import connect
        from wap_day2 import stock_wap_native

        with connect() as conn:
            return stock_wap_native.publish(conn, audited)

    publish(audit(write()))


dataexpert_stock_wap_snowflake()
