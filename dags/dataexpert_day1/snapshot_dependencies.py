"""Airflow dependencies for consumers of the assigned Glue snapshot table."""
from contextlib import closing
from datetime import date, timedelta

from airflow.sdk import Asset, get_current_context, task

from dataexpert_day1.glue_snapshots import snapshot_target
from dataexpert_day1.warehouse import connect

# Logical lineage only. Physical table names come from each student's environment.
LESSON_SNAPSHOTS = Asset("dataexpert_glue_lesson_snapshots")
LESSON_EMBEDDINGS = Asset("dataexpert_lesson_embeddings")
LESSON_EMBEDDING_BATCH = Asset("dataexpert_lesson_embedding_batch")
ANALYTICS_TABLES = [Asset(f"dataexpert_{table}") for table in (
    "lesson_daily", "program_daily", "program_cumulative", "snapshot_days"
)]


def resolve_snapshot_spec(conf, window=1, history=False):
    if conf.get("mode", "live") != "live":
        raise ValueError("This DAG reads live DataExpert captures only")
    raw_date = conf.get("snapshot_date")
    try:
        day = date.fromisoformat(raw_date)
        if day.isoformat() != raw_date:
            raise ValueError
    except (ValueError, TypeError):
        raise ValueError("Set snapshot_date explicitly (YYYY-MM-DD UTC)") from None

    spec = {"snapshot_date": raw_date, "target": snapshot_target()}
    if history:
        lesson_id, window = conf.get("lesson_id"), conf.get("days", 3)
        if type(lesson_id) is not int or lesson_id < 1:
            raise ValueError("Set lesson_id to a positive integer")
        if type(window) is not int or not 1 <= window <= 31:
            raise ValueError("days must be an integer from 1 to 31")
        spec["lesson_id"] = lesson_id
    spec["dates"] = [(day - timedelta(days=offset)).isoformat()
                     for offset in range(window - 1, -1, -1)]
    return spec


@task
def resolve_snapshot_input(window=1, history=False):
    conf = get_current_context()["dag_run"].conf or {}
    return resolve_snapshot_spec(conf, window=window, history=history)


def missing_snapshot_dates(conn, target, days):
    """Check only the requested dates; the writer commits each date atomically."""
    placeholders = ", ".join("?" for _ in days)
    with closing(conn.cursor()) as cursor:
        cursor.execute(
            f'''SELECT DISTINCT "snapshot_date" FROM {target}
                WHERE "snapshot_date" IN ({placeholders})''',
            tuple(days),
        )
        visible = {row[0] for row in cursor.fetchall()}
    return [day for day in days if day not in visible]


@task.sensor(mode="reschedule", poke_interval=60, timeout=30 * 60, inlets=[LESSON_SNAPSHOTS])
def wait_for_glue_snapshots(spec, current_only=False):
    dates = [spec["snapshot_date"]] if current_only else spec["dates"]
    days = [date.fromisoformat(value) for value in dates]
    with connect() as conn:
        missing = missing_snapshot_dates(conn, spec["target"], days)
    if missing:
        print("Waiting for Glue snapshots: " + ", ".join(day.isoformat() for day in missing))
    return not missing
