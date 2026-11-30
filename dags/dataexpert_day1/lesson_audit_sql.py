"""Run the day-over-day audit in Snowflake against Glue-backed Iceberg."""
from contextlib import closing
from datetime import timedelta

from dataexpert_day1.warehouse import SQL


def day_over_day(conn, target, day):
    """The caller supplies a validated, quoted target from snapshot_target()."""
    yesterday = day - timedelta(days=1)
    query = (SQL / "lesson_day_over_day.sql").read_text(encoding="utf-8")
    query = query.replace("{{snapshot_table}}", target)
    with closing(conn.cursor()) as cursor:
        cursor.execute(query, (yesterday, day))
        rows = cursor.fetchall()

    p_rows, p_ids, p_hashes, c_rows, c_ids, c_hashes, *totals = rows[0][:10]
    for date, row_count, unique_ids, hash_count in (
        (yesterday, p_rows, p_ids, p_hashes), (day, c_rows, c_ids, c_hashes)
    ):
        if not row_count:
            raise ValueError(f"No Glue snapshot for {date}. Run dataexpert_glue_iceberg_snapshots on that UTC day.")
        if row_count != unique_ids or row_count != hash_count:
            raise ValueError(f"Invalid Glue snapshot for {date}: expected one nonempty hash per unique lesson ID.")

    counts = dict(zip(("added", "removed", "changed", "unchanged"), totals))
    sample = [
        {"lesson_id": lesson_id, "status": status,
         "previous_sha256": before, "current_sha256": after}
        for *_, lesson_id, status, before, after in rows
        if lesson_id is not None
    ]
    return {
        "mode": "live", "previous_date": yesterday.isoformat(), "snapshot_date": day.isoformat(),
        "counts": counts, "change_sample": sample,
        "sample_truncated": sum(totals) - counts["unchanged"] > len(sample),
    }
