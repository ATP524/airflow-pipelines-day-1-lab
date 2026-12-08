from datetime import date
from unittest.mock import Mock

import pytest

from wap_day2 import stock_wap_native as native

DAY = date(2026, 1, 2)
CANDIDATE = {"stage": native._stage_name("test-run"), "date": DAY.isoformat()}
PASS = (1234, 2, 1, *([True] * 7))


def statements(cursor):
    return [call.args[0] for call in cursor.execute.call_args_list]


def test_write_uses_run_specific_table_and_bound_values():
    conn = Mock()
    cursor = conn.cursor.return_value
    assert native.write(conn, DAY, "test-run", fetch=lambda _: [
        {"ticker": "AAA"}, {"ticker": "BBB"},
    ]) == CANDIDATE
    create, begin, delete, insert, commit = statements(cursor)
    assert create == f"CREATE TRANSIENT TABLE IF NOT EXISTS {CANDIDATE['stage']} LIKE {native.TARGET}"
    assert (begin, commit) == ("BEGIN", "COMMIT")
    assert delete == f"DELETE FROM {CANDIDATE['stage']}"
    assert insert.count("?") == 2 * len(native.FIELDS)
    params = cursor.execute.call_args_list[3].args[1]
    assert params.count(DAY) == 2
    assert "AAA" in params and "BBB" in params


def test_audit_reads_staging_and_published_baseline():
    conn = Mock()
    cursor = conn.cursor.return_value
    cursor.fetchone.return_value = PASS
    assert native.audit(conn, CANDIDATE) == {
        **CANDIDATE, "rows": 2, "previous_rows": 1, "fingerprint": 1234,
    }
    sql, params = cursor.execute.call_args.args
    assert f"FROM {CANDIDATE['stage']}" in sql
    assert f"FROM {native.TARGET}" in sql
    assert "HASH_AGG(*)" in sql
    assert params == (DAY, DAY)


@pytest.mark.parametrize("fingerprint, final_statement", [(1234, "COMMIT"), (2345, "ROLLBACK")])
def test_publish_commits_only_when_copied_rows_match(fingerprint, final_statement):
    conn = Mock()
    cursor = conn.cursor.return_value
    cursor.fetchone.return_value = (fingerprint, *PASS[1:])
    audited = {**CANDIDATE, "rows": 2, "fingerprint": 1234}
    if final_statement == "ROLLBACK":
        with pytest.raises(ValueError, match="changed after audit"):
            native.publish(conn, audited)
    else:
        assert native.publish(conn, audited) == audited

    begin, delete, insert, recheck, end = statements(cursor)
    assert (begin, end) == ("BEGIN", final_statement)
    assert delete == f'DELETE FROM {native.TARGET} WHERE "date" = ?'
    assert f'FROM {CANDIDATE["stage"]} WHERE "date" = ?' in insert
    assert f"FROM {native.TARGET}" in recheck


def test_failed_audit_propagates_check_name():
    conn = Mock()
    conn.cursor.return_value.fetchone.return_value = (1234, 2, 1, True, False, *([True] * 5))
    with pytest.raises(ValueError, match="there_is_no_duplicates"):
        native.audit(conn, CANDIDATE)
