"""Inspect saved Glue snapshots without fetching the API."""
from collections import Counter
from datetime import timedelta

from dataexpert_day1.glue_snapshots import read_snapshot


def capture_summary(conn, target, day):
    rows = read_snapshot(conn, target, day)
    programs = Counter(row["program_id"] for row in rows)
    top = sorted(programs.items(), key=lambda pair: (-pair[1], pair[0]))[:10]
    return {"mode": "live", "snapshot_date": day.isoformat(), "lesson_count": len(rows),
            "program_count": len(programs),
            "top_programs": [{"program_id": program, "lesson_count": count}
                             for program, count in top]}


def lesson_history(conn, target, day, lesson_id, days):
    records = []
    for offset in range(days - 1, -1, -1):
        current = day - timedelta(days=offset)
        rows = read_snapshot(conn, target, current)
        hashes = {row["lesson_id"]: row["content_sha256"] for row in rows}
        if len(hashes) != len(rows) or not all(hashes.values()):
            raise ValueError(f"Invalid Glue snapshot for {current}: expected one hash per lesson ID.")
        digest = hashes.get(lesson_id)
        previous = records[-1]["content_sha256"] if records else None
        if digest is None:
            status = "removed" if previous is not None else "absent"
        elif previous is None:
            status = "added" if records else "present"
        else:
            status = "unchanged" if previous == digest else "changed"
        records.append({"snapshot_date": current.isoformat(), "status": status,
                        "content_sha256": digest})
    return {"mode": "live", "lesson_id": lesson_id, "history": records}
