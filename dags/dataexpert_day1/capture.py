"""Freeze one normalized DataExpert catalog snapshot per UTC date."""
import json
import os
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

API_URL = "https://www.dataexpert.io/api/v1/lesson"
FIELDS = ("lesson_id", "program_id", "title")
PROJECT = Path(__file__).resolve().parents[2]


def normalize(payload):
    """Reject ambiguous keys before writing anything; sort for stable replays."""
    if not isinstance(payload, dict) or not isinstance(payload.get("lessons"), list):
        raise ValueError("Expected a JSON object with a lessons list")
    lessons = {}
    for item in payload["lessons"]:
        if not isinstance(item, dict):
            raise ValueError("Expected a lesson object")
        lesson_id, program_id, title = (item.get(field) for field in FIELDS)
        if (type(lesson_id) is not int or type(program_id) is not int
                or lesson_id < 1 or program_id < 1
                or not isinstance(title, str) or not title.strip()):
            raise ValueError("A lesson is missing a valid ID, program ID, or title")
        row = (lesson_id, program_id, title)
        if lesson_id in lessons and lessons[lesson_id] != row:
            raise ValueError(f"Conflicting records for lesson_id {lesson_id}")
        lessons[lesson_id] = row
    if not lessons:
        raise ValueError("Empty catalog: refusing to publish a capture")
    return [dict(zip(FIELDS, lessons[key])) for key in sorted(lessons)]


def fetch_live():
    import requests

    key = os.environ.get("DATAEXPERT_API_KEY", "").strip()
    if not key:
        raise ValueError("Set DATAEXPERT_API_KEY using your DataExpert onboarding key")
    with requests.get(API_URL, headers={"Authorization": f"Bearer {key}",
                                       "Accept": "application/json"},
                      timeout=(10, 45), allow_redirects=False) as response:
        if response.status_code in (401, 403):
            raise RuntimeError(f"DataExpert rejected the key (HTTP {response.status_code})")
        if response.status_code != 200:
            raise RuntimeError(f"DataExpert lesson request failed (HTTP {response.status_code})")
        try:
            return response.json()
        except ValueError:
            raise ValueError("DataExpert returned invalid JSON") from None


def source_payload(mode, snapshot_date):
    if mode == "fixture":
        path = PROJECT / "fixtures" / f"{snapshot_date.isoformat()}.json"
        if not path.is_file():
            raise ValueError(f"No fixture for {snapshot_date}")
        return json.loads(path.read_text(encoding="utf-8"))
    if snapshot_date != datetime.now(timezone.utc).date():
        raise ValueError("The live API has no historical snapshots. Replay a saved capture instead.")
    return fetch_live()


@contextmanager
def open_table(mode):
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import IdentityTransform
    from pyiceberg.types import DateType, LongType, NestedField, StringType

    if mode not in {"live", "fixture"}:
        raise ValueError("Use live or fixture")
    root = Path(os.environ.get("DAY1_ICEBERG_DIR", PROJECT / ".iceberg")).resolve()
    root.mkdir(parents=True, exist_ok=True)
    with SqlCatalog("day1", uri=f"sqlite:///{root / 'catalog.db'}", warehouse=root.as_uri()) as catalog:
        catalog.create_namespace_if_not_exists(mode)
        yield catalog.create_table_if_not_exists(
            (mode, "lesson_capture"),
            schema=Schema(
                NestedField(1, "snapshot_date", DateType(), required=True),
                NestedField(2, "lesson_id", LongType(), required=True),
                NestedField(3, "program_id", LongType(), required=True),
                NestedField(4, "title", StringType(), required=True),
            ),
            partition_spec=PartitionSpec(
                PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="snapshot_date")
            ),
        )


def read_capture(mode, snapshot_date):
    from pyiceberg.expressions import EqualTo

    with open_table(mode) as table:
        return table.scan(
            row_filter=EqualTo("snapshot_date", snapshot_date.isoformat())
        ).to_arrow().to_pylist()


def capture(mode, snapshot_date, source=source_payload):
    """Only one writer may capture into this catalog at a time (see the DAG)."""
    import pyarrow as pa

    from pyiceberg.expressions import EqualTo

    predicate = EqualTo("snapshot_date", snapshot_date.isoformat())
    with open_table(mode) as table:
        existing = table.scan(row_filter=predicate).count()
        if existing:
            return existing
        records = normalize(source(mode, snapshot_date))
        batch = pa.Table.from_pylist(
            [{"snapshot_date": snapshot_date, **row} for row in records],
            schema=pa.schema([
                pa.field("snapshot_date", pa.date32(), nullable=False),
                pa.field("lesson_id", pa.int64(), nullable=False),
                pa.field("program_id", pa.int64(), nullable=False),
                pa.field("title", pa.string(), nullable=False),
            ]),
        )
        # Append only after proving this date is absent. The DAG serializes writers.
        table.append(batch)
        return len(batch)


if __name__ == "__main__":
    # Student preflight: HTTP check only. No Iceberg or Snowflake writes.
    rows = normalize(fetch_live())
    print(f"Key works: {len(rows)} lessons across {len({row['program_id'] for row in rows})} programs.")
