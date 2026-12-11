"""Write, audit, and publish a daily stock ticker partition with PyIceberg."""
import os
from hashlib import sha256

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.update import (
    AssertRefSnapshotId, AssertTableUUID, RemoveSnapshotRefUpdate, SetSnapshotRefUpdate,
)
from pyiceberg.table.update.snapshot import ManageSnapshots
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import BooleanType, DateType, NestedField, StringType

from wap_day2.stock_wap_feed import FIELDS, fetch_tickers

SCHEMA = Schema(*(
    NestedField(i, name, {"active": BooleanType(), "date": DateType()}.get(name, StringType()))
    for i, name in enumerate(FIELDS, 1)
))
PARTITION = PartitionSpec(PartitionField(
    source_id=SCHEMA.find_field("date").field_id,
    field_id=1000, transform=IdentityTransform(), name="date",
))


# Matches the original Glue job's warehouse prefix and the repo's default bucket.
STOCK_WAP_WAREHOUSE = "s3://zachwilsonsorganization-522/ce557692-2f28-41e8-8250-8608042d2acb/"


def catalog_and_target():
    target = os.environ.get("STOCK_WAP_TABLE", "").strip()
    if len(target.split(".")) != 2 or not all(target.split(".")):
        raise ValueError("Set STOCK_WAP_TABLE to your assigned Glue database.table")
    properties = {
        "type": "glue",
        "warehouse": STOCK_WAP_WAREHOUSE,
        "client.region": "us-west-2",
    }
    return load_catalog("stock_wap", **properties), target


def _head(table, branch="main"):
    ref = table.refs().get(branch)
    return ref.snapshot_id if ref else None


def dedupe_and_clean(tickers):
    """Return one cleaned copy of each ticker row, shaped to pass the audit's quality checks.

    - there_is_no_duplicates: keep the first row for each ticker.
    - ticker_is_always_not_null: drop rows whose ticker is missing, None, or blank.
    - all_us_stocks_in_usd: lowercase currency_name. Indices have no currency, so a missing or
      None value stays as it is (NULL).
    - all_otc_stocks_in_grey_or_link: an OTC row with no primary_exchange (missing, None, or
      blank) gets 'OTC Link'. Any other value is left alone so the audit can still flag it.
    Input rows are copied, not mutated.
    """
    seen = set()
    cleaned = []
    for row in tickers:
        ticker = row.get("ticker")
        if not isinstance(ticker, str) or not ticker.strip() or ticker in seen:
            continue
        seen.add(ticker)
        row = dict(row)
        if isinstance(row.get("currency_name"), str):
            row["currency_name"] = row["currency_name"].lower()
        if row.get("market") == "otc" and not row.get("primary_exchange"):
            row["primary_exchange"] = "OTC Link"
        cleaned.append(row)
    return cleaned


def stage(catalog, target, day, run_id, fetch=fetch_tickers):
    """Replace this date on a private branch; pass only snapshot metadata to Airflow."""
    table = catalog.create_table_if_not_exists(target, SCHEMA, partition_spec=PARTITION)
    branch = f"audit_{sha256(run_id.encode()).hexdigest()[:32]}"
    if (staged_id := _head(table, branch)) is not None:
        summary = table.snapshot_by_id(staged_id).summary
        return {
            "target": target, "branch": branch, "snapshot_id": staged_id,
            "base_id": int(summary["wap_day2-base"]) if summary["wap_day2-base"] else None,
            "date": summary["wap_day2-date"],
        }

    base_id = _head(table)
    records = dedupe_and_clean(fetch(day))
    if not records:
        raise ValueError(f"The ticker API returned no rows for {day}")
    data = pa.Table.from_pylist(
        [{**row, "date": day} for row in records], schema=SCHEMA.as_arrow(),
    )
    if base_id is None:
        # Iceberg requires a main snapshot before the first branch write.
        table.append(data.slice(0, 0))
        base_id = _head(table)
    properties = {"wap_day2-date": day.isoformat(), "wap_day2-base": str(base_id)}
    with table.transaction() as txn:
        ManageSnapshots(txn).create_branch(base_id, branch).commit()
        txn.overwrite(
            data, overwrite_filter=EqualTo("date", day.isoformat()),
            branch=branch, snapshot_properties=properties,
        )
    return {
        "target": target, "branch": branch, "snapshot_id": _head(table, branch),
        "base_id": base_id, "date": day.isoformat(),
    }


def publish(table, audited):
    """Promote only the audited snapshot, without moving main backward."""
    branch, snapshot_id, base_id = (audited[key] for key in ("branch", "snapshot_id", "base_id"))
    main_id, branch_id = _head(table), _head(table, branch)
    if main_id == snapshot_id and branch_id is None:
        return audited  # The previous attempt already committed.
    if main_id != base_id or branch_id != snapshot_id:
        raise RuntimeError("main or the audit branch changed; restage and audit before publishing")

    snapshot = table.snapshot_by_id(snapshot_id)
    while snapshot is not None and snapshot.snapshot_id != base_id:
        if snapshot.parent_snapshot_id == base_id:
            break
        if snapshot.parent_snapshot_id is None:
            snapshot = None
        else:
            snapshot = table.snapshot_by_id(snapshot.parent_snapshot_id)
    if snapshot is None:
        raise RuntimeError("The audit snapshot does not descend from the staging base")

    # Transaction stages only one requirement per type. Send both ref
    # requirements explicitly so an update to either head aborts the commit.
    table.catalog.commit_table(
        table,
        requirements=(
            AssertTableUUID(uuid=table.metadata.table_uuid),
            AssertRefSnapshotId(ref="main", snapshot_id=base_id),
            AssertRefSnapshotId(ref=branch, snapshot_id=snapshot_id),
        ),
        updates=(
            SetSnapshotRefUpdate(ref_name="main", type="branch", snapshot_id=snapshot_id),
            RemoveSnapshotRefUpdate(ref_name=branch),
        ),
    )
    return audited
