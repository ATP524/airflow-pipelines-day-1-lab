from datetime import date, timedelta
from unittest.mock import Mock

import pytest
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import CommitFailedException

from wap_day2 import stock_wap, stock_wap_audit

DAY = date(2026, 1, 2)
TARGET = "lab.tickers"


@pytest.fixture
def catalog(tmp_path):
    # BL-2: the in-memory catalog is a SQL catalog and needs SQLAlchemy 2.x (pyiceberg[sql-sqlite]).
    # An environment problem, not a code bug, so skip with a reason instead of marking xfail.
    pytest.importorskip("sqlalchemy", minversion="2.0", reason="BL-2: needs SQLAlchemy>=2.0 for pyiceberg's in-memory catalog")
    catalog = load_catalog("test", type="in-memory", warehouse=tmp_path.as_uri())
    catalog.create_namespace("lab")
    return catalog


def rows(*tickers):
    return lambda _: [
        {"ticker": ticker, "market": "stocks", "locale": "us",
         "currency_name": "usd", "name": ticker, "primary_exchange": "XNYS"}
        for ticker in tickers
    ]


def stage(catalog, run_id, *tickers, day=DAY):
    return stock_wap.stage(catalog, TARGET, day, run_id, fetch=rows(*tickers))


@pytest.fixture(autouse=True)
def snowflake_database(monkeypatch):
    monkeypatch.setenv("GLUE_ICEBERG_DATABASE", "DAY1_GLUE")


def audit(catalog, candidate, *, counts=(1, 0), failed=None):
    conn = Mock()
    cursor = conn.cursor.return_value
    cursor.fetchone.return_value = (*counts, *(
        name != failed for name in stock_wap_audit.CHECK_NAMES
    ))
    audited = stock_wap_audit.audit(conn, candidate)
    cursor.execute.assert_called_once()
    sql, params = cursor.execute.call_args.args
    assert f'"DAY1_GLUE"."lab"."tickers" AT (VERSION => {candidate["snapshot_id"]})' in sql
    assert f'"DAY1_GLUE"."lab"."tickers" AT (VERSION => {candidate["base_id"]})' in sql
    assert params == (date.fromisoformat(candidate["date"]),) * 2
    cursor.close.assert_called_once_with()
    return audited


def publish(catalog, audited):
    return stock_wap.publish(catalog.load_table(TARGET), audited)


def main_rows(catalog):
    return {
        (row["date"], row["ticker"])
        for row in catalog.load_table(TARGET).scan().to_arrow().to_pylist()
    }


def test_stage_is_invisible_and_publish_is_retry_safe(catalog):
    candidate = stage(catalog, "first", "ABC")
    assert main_rows(catalog) == set()
    assert stage(catalog, "first", "DIFFERENT") == candidate

    audited = audit(catalog, candidate)
    assert audited["previous_rows"] == 0
    assert publish(catalog, audited) == audited
    assert publish(catalog, audited) == audited
    assert candidate["branch"] not in catalog.load_table(TARGET).refs()
    assert main_rows(catalog) == {(DAY, "ABC")}


def test_replaces_only_the_run_date(catalog):
    yesterday = DAY - timedelta(days=1)
    publish(catalog, audit(catalog, stage(catalog, "previous", "OLD", day=yesterday)))
    publish(catalog, audit(catalog, stage(catalog, "first", "ABC")))
    candidate = stage(catalog, "replace", "DEF")
    assert main_rows(catalog) == {(yesterday, "OLD"), (DAY, "ABC")}
    audited = audit(catalog, candidate, counts=(1, 1))
    assert audited["previous_rows"] == 1
    publish(catalog, audited)
    assert main_rows(catalog) == {(yesterday, "OLD"), (DAY, "DEF")}


@pytest.mark.parametrize(
    "tickers, expected", [(("DUP", "DUP"), "there_is_no_duplicates"), (("SMALL",), "tickers_are_growing")],
)
def test_failed_audit_leaves_main_unchanged(catalog, tickers, expected):
    yesterday = DAY - timedelta(days=1)
    publish(catalog, audit(catalog, stage(catalog, "previous", "A", "B", day=yesterday)))
    candidate = stage(catalog, "invalid", *tickers)
    with pytest.raises(ValueError, match=expected):
        audit(catalog, candidate, counts=(len(tickers), 2), failed=expected)
    assert main_rows(catalog) == {(yesterday, "A"), (yesterday, "B")}
    assert candidate["branch"] in catalog.load_table(TARGET).refs()


def test_publish_rejects_a_stale_main(catalog):
    stale = audit(catalog, stage(catalog, "stale", "ABC"))
    winner = audit(catalog, stage(catalog, "winner", "DEF"))
    publish(catalog, winner)
    with pytest.raises(RuntimeError, match="restage and audit"):
        publish(catalog, stale)
    assert main_rows(catalog) == {(DAY, "DEF")}


def test_publish_commit_checks_branch_against_current_metadata(catalog):
    candidate = audit(catalog, stage(catalog, "first", "ABC"))
    stale_table = catalog.load_table(TARGET)
    catalog.load_table(TARGET).manage_snapshots().remove_branch(candidate["branch"]).commit()

    with pytest.raises(CommitFailedException):
        stock_wap.publish(stale_table, candidate)
    assert main_rows(catalog) == set()


@pytest.mark.parametrize("row,error", [
    (None, RuntimeError),
    ((1, 0, True, None, True, True, True, True, True), ValueError),
])
def test_snowflake_audit_fails_closed(row, error):
    conn = Mock()
    conn.cursor.return_value.fetchone.return_value = row
    candidate = {"target": TARGET, "date": DAY.isoformat(), "snapshot_id": 123, "base_id": 456}
    with pytest.raises(error):
        stock_wap_audit.audit(conn, candidate)
    conn.cursor.return_value.close.assert_called_once_with()


@pytest.mark.parametrize("snapshot_id", [None, True, -1, "123", "1); SELECT 1"])
def test_snowflake_audit_rejects_invalid_snapshot_ids(snapshot_id):
    conn = Mock()
    candidate = {"target": TARGET, "date": DAY.isoformat(), "snapshot_id": snapshot_id, "base_id": 456}
    with pytest.raises(ValueError, match="snapshot ID"):
        stock_wap_audit.audit(conn, candidate)
    conn.cursor.assert_not_called()
