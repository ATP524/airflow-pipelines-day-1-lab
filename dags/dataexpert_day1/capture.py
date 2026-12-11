"""Freeze one normalized DataExpert catalog snapshot per UTC date."""
import json
import os
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path

API_URL = "https://www.dataexpert.io/api/v1/lesson"
FIELDS = ("lesson_id", "program_id", "title")
PROJECT = Path(__file__).resolve().parents[2]


def normalize(payload, *, include_content=False):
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
        # Object key order (including nested keys) is immaterial. Array order is content.
        canonical = json.dumps(item, sort_keys=True, separators=(",", ":"),
                               ensure_ascii=False, allow_nan=False)
        digest = sha256(canonical.encode("utf-8")).hexdigest()
        if lesson_id in lessons and lessons[lesson_id]["content_sha256"] != digest:
            raise ValueError(f"Conflicting records for lesson_id {lesson_id}")
        lessons[lesson_id] = dict(zip(FIELDS, (lesson_id, program_id, title)),
                                  content_sha256=digest)
        if include_content:
            lessons[lesson_id]["content_json"] = canonical
    if not lessons:
        raise ValueError("Empty catalog: refusing to publish a capture")
    return [lessons[key] for key in sorted(lessons)]


def fetch_live():
    import requests

    key = os.environ.get("DATAEXPERT_API_KEY", "").strip()
    if not key:
        raise ValueError(
            "Set DATAEXPERT_API_KEY in your local .env (it reloads on the next run). "
            "Get the key at https://www.dataexpert.io/onboarding?program_id=908."
        )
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


def source_payload(snapshot_date):
    if snapshot_date != datetime.now(timezone.utc).date():
        raise ValueError("The live API has no historical snapshots. Replay a saved capture instead.")
    return fetch_live()


if __name__ == "__main__":
    # Student preflight: HTTP check only. No Iceberg or Snowflake writes.
    rows = normalize(fetch_live())
    print(f"Key works: {len(rows)} lessons across {len({row['program_id'] for row in rows})} programs.")
