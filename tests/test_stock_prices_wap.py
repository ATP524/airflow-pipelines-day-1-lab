"""Offline tests for the Day 2 stock-price homework.

No live keys, no Snowflake. The feed, the universe read, staging, audit, and
publish are driven with fakes so each rule can be proven in isolation. Run with:

    PYTHONPATH=dags python -m pytest -q tests/test_stock_prices_wap.py
"""
import datetime as dt
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from wap_day2 import stock_prices, stock_prices_audit, stock_prices_feed
from wap_day2.assets import STOCK_TICKERS_PUBLISHED
from wap_day2.stock_prices_wap_dag import defer_reason, resolve_events, resolve_manual

DAY = dt.date(2026, 12, 11)
SNAPSHOT = 6368881082075332268
TARGET = "atp524.stock_tickers_lab"
UTC = dt.timezone.utc


class FakeAsset:
    """Hashable stand-in for Asset, which this SDK cannot hash (extra is a dict)."""

    def __init__(self, name):
        self.name = name
        self.uri = name


OUR_ASSET = FakeAsset(STOCK_TICKERS_PUBLISHED.name)


def event(date_value, target=TARGET, snapshot=SNAPSHOT, timestamp=None):
    return SimpleNamespace(
        extra={"date": date_value, "target": target, "snapshot_id": snapshot},
        timestamp=timestamp or dt.datetime(2026, 12, 13, 1, 52, tzinfo=UTC),
    )


class EventHandoffTests(unittest.TestCase):
    def test_grouped_events_process_every_distinct_date(self):
        context = {"triggering_asset_events": {OUR_ASSET: [
            event("2026-12-11"),
            event("2026-12-10", snapshot=111),
        ]}}
        items = resolve_events(context)
        self.assertEqual([item["date"] for item in items], ["2026-12-10", "2026-12-11"])

    def test_repeated_events_for_one_date_use_the_latest_timestamp(self):
        context = {"triggering_asset_events": {OUR_ASSET: [
            event("2026-12-11", snapshot=111, timestamp=dt.datetime(2026, 12, 13, 1, tzinfo=UTC)),
            event("2026-12-11", snapshot=222, timestamp=dt.datetime(2026, 12, 13, 9, tzinfo=UTC)),
        ]}}
        items = resolve_events(context)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["snapshot_id"], 222)

    def test_a_string_key_also_matches(self):
        context = {"triggering_asset_events": {STOCK_TICKERS_PUBLISHED.name: [event("2026-12-11")]}}
        self.assertEqual(len(resolve_events(context)), 1)

    def test_other_assets_are_ignored(self):
        other = FakeAsset("some_other_asset")
        context = {"triggering_asset_events": {other: [event("2026-12-11")]}}
        self.assertEqual(resolve_events(context), [])

    def test_incomplete_metadata_fails(self):
        broken = SimpleNamespace(extra={"date": "2026-12-11"}, timestamp=None)
        context = {"triggering_asset_events": {OUR_ASSET: [broken]}}
        with self.assertRaisesRegex(ValueError, "missing"):
            resolve_events(context)

    def test_a_bad_date_fails(self):
        context = {"triggering_asset_events": {OUR_ASSET: [event("12/11/2026")]}}
        with self.assertRaises(ValueError):
            resolve_events(context)

    def test_manual_replay_requires_all_three_values(self):
        with self.assertRaisesRegex(ValueError, "date.*target.*snapshot_id|snapshot_id"):
            resolve_manual({"date": "2026-12-11"})

    def test_manual_replay_uses_the_supplied_values(self):
        items = resolve_manual({"date": "2026-12-11", "target": TARGET, "snapshot_id": str(SNAPSHOT)})
        self.assertEqual(items[0]["snapshot_id"], SNAPSHOT)


class FakeResponse:
    def __init__(self, status_code, payload=None):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self.responses.pop(0)


BARS = [
    {"T": "AAPL", "o": 10, "h": 11, "l": 9.5, "c": 10.5, "v": 100, "vw": 10.2, "t": 1765411200000},
    {"T": " brk.b ", "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 10.5, "t": 1765411200000},
]


class FeedTests(unittest.TestCase):
    def test_a_session_is_final_only_after_the_close_and_publication(self):
        monday = dt.date(2026, 12, 14)
        before_close = dt.datetime(2026, 12, 14, 10, 0, tzinfo=dt.timezone.utc)
        after_close = dt.datetime(2026, 12, 14, 22, 0, tzinfo=dt.timezone.utc)
        self.assertFalse(stock_prices_feed.session_is_final(monday, now=before_close))
        self.assertTrue(stock_prices_feed.session_is_final(monday, now=after_close))
        self.assertTrue(stock_prices_feed.session_is_final(monday, now=dt.datetime(2026, 12, 15, tzinfo=dt.timezone.utc)))

    def test_the_midnight_ticker_event_defers_a_trading_day_that_has_not_opened(self):
        # Reproduces the 2026-12-14 00:02 UTC failure: ticker publish fires at
        # 00:00 for the same date; the price DAG must defer, not ask and get 403.
        monday = dt.date(2026, 12, 14)
        at_midnight = dt.datetime(2026, 12, 14, 0, 2, 32, tzinfo=dt.timezone.utc)
        self.assertEqual(defer_reason(monday, now=at_midnight), "session not final yet")
        self.assertIsNone(defer_reason(monday, now=dt.datetime(2026, 12, 14, 23, 0, tzinfo=dt.timezone.utc)))

    def test_a_weekend_still_defers_as_a_market_closure(self):
        self.assertEqual(defer_reason(dt.date(2026, 12, 13)), "market closure")

    def test_matching_reports_counts_and_sample(self):
        report = stock_prices_feed.match_bars(BARS, ["AAPL", "BRK.B", "MISSING"], DAY)
        self.assertEqual((report["eligible"], report["returned"], report["matched"]), (3, 2, 2))
        self.assertEqual(report["missing_sample"], ["MISSING"])
        self.assertEqual(report["rows"][0]["ticker"], "AAPL")
        self.assertEqual(report["rows"][1]["ticker"], "BRK.B")

    def test_identical_duplicate_bars_are_collapsed_and_counted(self):
        report = stock_prices_feed.match_bars([BARS[0], dict(BARS[0])], ["AAPL"], DAY)
        self.assertEqual(report["matched"], 1)
        self.assertEqual(report["duplicate_bars"], 1)

    def test_conflicting_bars_are_quarantined_and_named(self):
        other = dict(BARS[0])
        other["c"] = 99
        report = stock_prices_feed.match_bars([BARS[0], BARS[1], other], ["AAPL", "BRK.B"], DAY)

        # The conflicting symbol is excluded, not guessed, and not counted as missing.
        self.assertEqual([row["ticker"] for row in report["rows"]], ["BRK.B"])
        self.assertEqual(report["ambiguous"], 1)
        self.assertEqual(report["ambiguous_sample"], ["AAPL"])
        self.assertNotIn("AAPL", report["missing_sample"])
        self.assertEqual(report["missing"], 0)
        self.assertIn("AAPL:", report["ambiguous_details"][0])
        self.assertIn("99", report["ambiguous_details"][0])

    def test_a_three_way_conflict_is_listed_once(self):
        first = dict(BARS[0])
        second = dict(BARS[0], c=99)
        third = dict(BARS[0], c=98)
        report = stock_prices_feed.match_bars([first, second, third], ["AAPL"], DAY)
        self.assertEqual(report["ambiguous"], 1)
        self.assertEqual(report["matched"], 0)
        self.assertIn("+1 more", report["ambiguous_details"][0])

    def test_a_closure_is_a_no_op_without_a_request(self):
        session = FakeSession([])
        report = stock_prices_feed.harvest(dt.date(2026, 12, 13), ["AAPL"], "key", session=session)
        self.assertTrue(report["closure"])
        self.assertEqual(session.calls, [])

    def test_an_empty_trading_day_fails(self):
        session = FakeSession([FakeResponse(200, {"status": "OK", "results": []})])
        with self.assertRaisesRegex(stock_prices_feed.FeedError, "no bars"):
            stock_prices_feed.harvest(DAY, ["AAPL"], "key", session=session)

    def test_transient_failures_are_retried_then_succeed(self):
        session = FakeSession([
            FakeResponse(429),
            FakeResponse(200, {"status": "OK", "results": BARS}),
        ])
        report = stock_prices_feed.harvest(DAY, ["AAPL", "BRK.B"], "key",
                                           session=session, sleep=lambda _: None)
        self.assertEqual(report["matched"], 2)
        self.assertEqual(len(session.calls), 2)

    def test_an_auth_failure_is_not_retried(self):
        session = FakeSession([FakeResponse(401)])
        with self.assertRaisesRegex(stock_prices_feed.FeedError, "401"):
            stock_prices_feed.harvest(DAY, ["AAPL"], "key", session=session)
        self.assertEqual(len(session.calls), 1)

    def test_the_key_travels_in_a_header(self):
        session = FakeSession([FakeResponse(200, {"status": "OK", "results": BARS})])
        stock_prices_feed.harvest(DAY, ["AAPL"], "secret-key", session=session)
        url, kwargs = session.calls[0]
        self.assertNotIn("secret-key", url)
        self.assertEqual(kwargs["headers"]["Authorization"], "Bearer secret-key")


class FakeCursor:
    """Scripted fetchone results; records every statement."""

    def __init__(self, connection, results=None):
        self.connection = connection
        self.results = list(results or [])

    def execute(self, statement, params=()):
        self.connection.executed.append((" ".join(statement.split()), params))
        self._next = self.results.pop(0) if self.results else None

    def executemany(self, statement, params):
        self.connection.executed.append((" ".join(statement.split()), len(params)))

    def fetchone(self):
        return self._next

    def fetchall(self):
        return []

    def close(self):
        pass


class FakeConnection:
    def __init__(self, results=None):
        self.executed = []
        self.cursor_instance = FakeCursor(self, results)

    def cursor(self):
        return self.cursor_instance


class PublishTests(unittest.TestCase):
    def test_the_fingerprint_query_quotes_a_mixed_case_stage_name(self):
        # Run IDs are lowercase, so a stage table keeps mixed case when created
        # quoted; an unquoted reference folds to upper case and misses it
        # (002003 "does not exist" on the audit task).
        name = "STOCK_PRICES_STAGE_manual__2026_12_13T04_00_32_00_00_2026_12_11"
        conn = FakeConnection([(5, "abc")])
        stock_prices.fingerprint(conn, name, DAY)
        sql = conn.executed[0][0]
        self.assertIn(f'FROM "{name}"', sql)
        self.assertNotIn(f"FROM {name}", sql)

    def test_matching_fingerprint_commits(self):
        conn = FakeConnection([None, None, None, (3, "abc")])
        result = stock_prices.publish(conn, "STOCK_PRICES_STAGE_x", DAY, 3, "abc")
        statements = [sql for sql, _ in conn.executed]
        self.assertEqual(statements[0], "BEGIN")
        self.assertIn("DELETE FROM STOCK_PRICES_PUBLISHED", statements[1])
        self.assertIn("INSERT INTO STOCK_PRICES_PUBLISHED", statements[2])
        self.assertEqual(statements[-1], "COMMIT")
        self.assertEqual(result["rows"], 3)

    def test_a_changed_stage_after_audit_rolls_back(self):
        conn = FakeConnection([None, None, None, (2, "different")])
        with self.assertRaisesRegex(ValueError, "publish verification failed"):
            stock_prices.publish(conn, "STOCK_PRICES_STAGE_x", DAY, 3, "abc")
        statements = [sql for sql, _ in conn.executed]
        self.assertEqual(statements[-1], "ROLLBACK")
        self.assertNotIn("COMMIT", statements)


class AuditTests(unittest.TestCase):
    CLEAN = (100, 100, 0, 0, 0, 0, 0, 0)

    def test_clean_rows_pass(self):
        conn = FakeConnection([self.CLEAN])
        checks = stock_prices_audit._stage_checks(conn, "STOCK_PRICES_STAGE_x", DAY, SNAPSHOT)
        self.assertTrue(all(ok for ok, _ in checks.values()))

    def test_each_defect_is_named(self):
        conn = FakeConnection([(100, 99, 1, 1, 1, 1, 1, 1)])
        checks = stock_prices_audit._stage_checks(conn, "STOCK_PRICES_STAGE_x", DAY, SNAPSHOT)
        failed = {name for name, (ok, _) in checks.items() if not ok}
        self.assertEqual(failed, {"unique grain", "positive prices", "ohlc consistency",
                                  "volume", "adjusted", "snapshot", "trade_date"})

    def test_day_over_day_blocks_a_sharp_drop(self):
        conn = FakeConnection([(dt.date(2026, 12, 10),), (1000,)])
        name, passed, detail = stock_prices_audit._day_over_day(conn, DAY, 800)
        self.assertEqual(name, "day-over-day")
        self.assertFalse(passed)
        self.assertIn("floor 900", detail)

    def test_day_over_day_allows_a_small_drop(self):
        conn = FakeConnection([(dt.date(2026, 12, 10),), (1000,)])
        self.assertTrue(stock_prices_audit._day_over_day(conn, DAY, 950)[1])

    def test_day_over_day_skips_without_a_baseline(self):
        conn = FakeConnection([(None,)])
        _, passed, detail = stock_prices_audit._day_over_day(conn, DAY, 10)
        self.assertTrue(passed)
        self.assertIn("no published baseline", detail)

    def test_day_over_day_skips_a_tiny_baseline(self):
        conn = FakeConnection([(dt.date(2026, 12, 10),), (50,)])
        _, passed, detail = stock_prices_audit._day_over_day(conn, DAY, 1)
        self.assertTrue(passed)
        self.assertIn("below", detail)

    def test_a_few_ambiguous_symbols_do_not_block(self):
        name, passed, detail = stock_prices_audit._ambiguous(
            {"eligible": 4000, "ambiguous": 1, "ambiguous_sample": ["TPC"]})
        self.assertEqual(name, "ambiguous symbols")
        self.assertTrue(passed)
        self.assertIn("1 of 4000", detail)
        self.assertIn("TPC", detail)

    def test_ambiguous_symbols_above_the_allowance_block(self):
        # 0.5% of 4,000 is 20; 21 exclusions means the extract is broken.
        _, passed, detail = stock_prices_audit._ambiguous({"eligible": 4000, "ambiguous": 21})
        self.assertFalse(passed)
        self.assertIn("allowance 20", detail)

    def test_ambiguity_rule_is_skipped_without_feed_counts(self):
        name, passed, detail = stock_prices_audit._ambiguous(None)
        self.assertTrue(passed)
        self.assertIn("rule skipped", detail)

    def test_publish_refuses_without_an_audit_result(self):
        with self.assertRaisesRegex(ValueError, "No audit result"):
            stock_prices_audit.require_passed(None)

    def test_publish_refuses_a_failed_audit(self):
        with self.assertRaisesRegex(ValueError, "Audit failed"):
            stock_prices_audit.require_passed(
                {"all_passed": False, "blocking_failures": ["day-over-day"], "fingerprint": "x"}
            )

    def test_publish_accepts_a_passed_audit(self):
        result = {"all_passed": True, "blocking_failures": [], "fingerprint": "x"}
        self.assertIs(stock_prices_audit.require_passed(result), result)


class UniverseTests(unittest.TestCase):
    def test_the_event_target_maps_to_the_linked_table(self):
        with patch.dict("os.environ", {"GLUE_ICEBERG_DATABASE": "DAY1_GLUE"}):
            self.assertEqual(stock_prices.linked_table(TARGET),
                             '"DAY1_GLUE"."atp524"."stock_tickers_lab"')

    def test_an_injected_target_is_rejected(self):
        with self.assertRaises(ValueError):
            stock_prices.linked_table('atp524.t; DROP TABLE x')

    def test_the_snapshot_must_be_an_integer(self):
        conn = FakeConnection([(1,)])
        with self.assertRaises(ValueError):
            stock_prices.partition_rows(conn, TARGET, "not-a-number", DAY)

    def test_stage_names_are_sanitised(self):
        self.assertEqual(stock_prices.stage_table("manual__2026-12-11T00:00:00+00:00"),
                         "STOCK_PRICES_STAGE_manual__2026_12_11T00_00_00_00_00")


if __name__ == "__main__":
    unittest.main()


class OutletTests(unittest.TestCase):
    """Check 4: only a successful publish can emit the asset event."""

    def test_only_publish_declares_the_outlet(self):
        import os
        from airflow.models import DagBag

        dags_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dags")
        dag = DagBag(dag_folder=dags_dir, include_examples=False).dags["dataexpert_stock_wap"]
        self.assertEqual(dag.get_task("write").outlets, [])
        self.assertEqual(dag.get_task("audit").outlets, [])
        self.assertEqual([asset.name for asset in dag.get_task("publish").outlets],
                         [STOCK_TICKERS_PUBLISHED.name])

    def test_the_event_is_yielded_only_after_the_storage_publish(self):
        # The publish task is a generator: if the Iceberg publish raises, the
        # yield is never reached, so no event exists to emit. This pins the
        # ordering so a future edit cannot yield before storing.
        import inspect

        from wap_day2 import stock_wap_dag

        source = inspect.getsource(stock_wap_dag)
        self.assertLess(source.index("stock_wap.publish("), source.index("yield ticker_event("))


@patch.dict("os.environ", {"GLUE_ICEBERG_DATABASE": "DAY1_GLUE"})
class SnapshotWaitTests(unittest.TestCase):
    """A not-yet-refreshed snapshot and a wrong ID look the same: retry, then explain."""

    class VersionUnavailable(Exception):
        errno = 4580

    class AccessDenied(Exception):
        errno = 3001

    class Conn:
        def __init__(self, errors):
            self.errors = list(errors)
            self.calls = 0

        def cursor(self):
            return self

        def execute(self, statement, params=()):
            self.calls += 1
            if self.errors:
                raise self.errors.pop(0)

        def fetchone(self):
            return (1,)

        def close(self):
            pass

    def test_a_refresh_is_retried_and_succeeds(self):
        conn = self.Conn([self.VersionUnavailable("004580 not available")])
        stock_prices.wait_for_snapshot(conn, TARGET, SNAPSHOT, DAY,
                                       timeout=1, sleep=lambda _: None)
        self.assertEqual(conn.calls, 2)

    def test_a_permission_error_is_not_retried(self):
        conn = self.Conn([self.AccessDenied("003001 not authorized")])
        with self.assertRaises(self.AccessDenied):
            stock_prices.wait_for_snapshot(conn, TARGET, SNAPSHOT, DAY,
                                           timeout=1, sleep=lambda _: None)
        self.assertEqual(conn.calls, 1)

    def test_the_timeout_names_the_date_snapshot_and_the_rounding_trap(self):
        conn = self.Conn([self.VersionUnavailable("004580 not available")])
        with self.assertRaisesRegex(ValueError, "2026-12-11.*6368881082075332000|ends in zeros"):
            stock_prices.wait_for_snapshot(conn, TARGET, 6368881082075332000, DAY,
                                           timeout=0, sleep=lambda _: None)
