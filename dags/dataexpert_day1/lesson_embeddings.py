"""Execute the preparation and vector SQL in separate Airflow tasks."""
from contextlib import closing, contextmanager
from datetime import timedelta

from dataexpert_day1.warehouse import SQL

MODEL = "snowflake-arctic-embed-l-v2.0"


@contextmanager
def transaction(conn):
    with closing(conn.cursor()) as cursor:
        cursor.execute("BEGIN")
        try:
            yield cursor
            cursor.execute("COMMIT")
        except Exception:
            cursor.execute("ROLLBACK")
            raise


def prepare_changes(conn, target, day, run_id):
    """Stage the full audited delta; target is quoted by snapshot_target()."""
    query = (SQL / "process_changed_lessons.sql").read_text(encoding="utf-8")
    query = query.replace("{{snapshot_table}}", target)
    with transaction(conn) as cursor:
        cursor.execute("DELETE FROM LESSON_EMBEDDING_BATCH WHERE run_id = ?", (run_id,))
        cursor.execute(query, (run_id, day, day - timedelta(days=1), MODEL))
        cursor.execute("""
            SELECT COUNT(*), COUNT(NULLIF(TRIM(content_json), ''))
            FROM LESSON_EMBEDDING_BATCH WHERE run_id = ?
        """, (run_id,))
        pending, ready = cursor.fetchone()
        if pending != ready:
            raise ValueError(
                f"{pending - ready} pending lesson versions for {day} have no stored content. "
                "Use Glue snapshots captured with content_json."
            )
    return {"snapshot_date": day.isoformat(), "run_id": run_id, "lessons_prepared": int(pending)}


def create_vectors(conn, batch):
    query = (SQL / "create_lesson_vectors.sql").read_text(encoding="utf-8")
    with transaction(conn) as cursor:
        cursor.execute(query.replace("{{model}}", MODEL), (batch["run_id"],))
        inserted = cursor.rowcount
        cursor.execute("DELETE FROM LESSON_EMBEDDING_BATCH WHERE run_id = ?", (batch["run_id"],))
    return {"snapshot_date": batch["snapshot_date"], "model": MODEL, "embeddings_written": inserted}
