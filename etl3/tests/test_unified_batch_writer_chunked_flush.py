"""Regression tests for UnifiedBatchWriter's chunked flush().

Context: a single multi-thousand-row flush() (one giant execute_values()
call for the whole batch) was observed twice in production dropping its
connection mid-statement (psycopg2.OperationalError: SSL connection has
been closed unexpectedly) during media consolidation, forcing the entire
batch to be redone on restart. flush() now commits in bounded chunks so a
dropped connection only costs the in-flight chunk.

No database -- execute_values() itself is mocked out so these tests check
flush()'s own chunking/pairing/commit-timing logic, not psycopg2 or SQL
correctness (that is covered by the live-DB tests in
test_phase5_incremental.py, which exercise add() against the real
crimes_unified table but never call flush()).
"""
from __future__ import annotations

import sys
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from etl3.merger import current_state as CS


class _FakeConn:
    def __init__(self):
        self.commit_count = 0

    def commit(self):
        self.commit_count += 1

    def cursor(self):
        cur = mock.MagicMock()
        cur.__enter__ = mock.MagicMock(return_value=cur)
        cur.__exit__ = mock.MagicMock(return_value=False)
        return cur


def _make_writer(n_rows: int, chunk_size: int):
    """A writer with n_rows already add()-ed, __init__ bypassed so no DB
    calls happen -- only flush()'s own logic is under test."""
    conn = _FakeConn()
    writer = CS.UnifiedBatchWriter.__new__(CS.UnifiedBatchWriter)
    writer.conn = conn
    writer.unified_table = "crimes_unified"
    writer.unified_pk_col = "crime_id"
    writer.entity = "crime"
    writer.counts = {"inserted": n_rows, "updated": 0, "unchanged": 0, "skipped_no_pk": 0}
    writer._pending_rows = {
        f"C{i}": {
            "crime_id": f"C{i}",
            "brief_facts": f"facts {i}",
            "current_source_run_id": "run-1",
            "current_as_of": None,
        }
        for i in range(n_rows)
    }
    writer._pending_change_log = [
        ("crime", f"C{i}", "brief_facts", None, f"facts {i}", None, "V2", "run-1", "initial_observation")
        for i in range(n_rows)
    ]
    writer._FLUSH_CHUNK_SIZE = chunk_size
    return writer, conn


def test_flush_empty_pending_is_a_noop():
    writer, conn = _make_writer(0, chunk_size=500)
    with mock.patch.object(CS, "execute_values") as ev:
        counts = writer.flush()
    assert ev.call_count == 0
    assert conn.commit_count == 0
    assert counts == {"inserted": 0, "updated": 0, "unchanged": 0, "skipped_no_pk": 0}


def test_flush_small_batch_is_a_single_chunk():
    """Common case (batch <= chunk size): one commit, same as before chunking."""
    writer, conn = _make_writer(3, chunk_size=500)
    with mock.patch.object(CS, "execute_values") as ev:
        writer.flush()
    assert conn.commit_count == 1
    assert ev.call_count == 2  # one change_log call + one upsert call


def test_flush_large_batch_splits_into_multiple_chunks_and_commits():
    writer, conn = _make_writer(1200, chunk_size=500)
    calls = []

    def fake_execute_values(_cur, sql, argslist):
        calls.append((sql, list(argslist)))

    with mock.patch.object(CS, "execute_values", side_effect=fake_execute_values):
        writer.flush()

    # ceil(1200 / 500) == 3 chunks, each with a change_log call + an upsert call
    assert conn.commit_count == 3
    assert len(calls) == 6


def test_flush_pairs_change_log_with_its_own_row_chunk():
    writer, conn = _make_writer(5, chunk_size=2)
    calls = []

    def fake_execute_values(_cur, sql, argslist):
        calls.append((sql, list(argslist)))

    with mock.patch.object(CS, "execute_values", side_effect=fake_execute_values):
        writer.flush()

    assert conn.commit_count == 3  # chunk sizes 2, 2, 1
    change_log_calls = [args for sql, args in calls if "change_log" in sql]
    upsert_calls = [args for sql, args in calls if "crimes_unified" in sql]
    assert [len(c) for c in change_log_calls] == [2, 2, 1]
    assert [len(c) for c in upsert_calls] == [2, 2, 1]
    # chunk 0's change_log entries reference exactly chunk 0's pks (C0, C1)
    chunk0_pks = {entry[1] for entry in change_log_calls[0]}
    assert chunk0_pks == {"C0", "C1"}


def test_flush_upsert_sql_still_uses_on_conflict_update():
    """Chunking must not have changed insert-only -- still an idempotent upsert."""
    writer, conn = _make_writer(2, chunk_size=500)
    seen_sql = []
    with mock.patch.object(CS, "execute_values", side_effect=lambda _c, sql, _a: seen_sql.append(sql)):
        writer.flush()
    upsert_sql = next(sql for sql in seen_sql if "crimes_unified" in sql)
    assert "ON CONFLICT (crime_id) DO UPDATE SET" in upsert_sql


def test_flush_stops_and_commits_only_completed_chunks_on_mid_batch_failure():
    """A dropped connection on chunk 2's upsert must not touch chunk 1
    (already committed) or chunk 3 (never attempted)."""
    writer, conn = _make_writer(5, chunk_size=2)  # chunks: [C0,C1], [C2,C3], [C4]
    call_n = 0

    def fake_execute_values(_cur, sql, _argslist):
        nonlocal call_n
        call_n += 1
        # calls: 1=chunk0 change_log, 2=chunk0 upsert, 3=chunk1 change_log,
        # 4=chunk1 upsert (fails here, simulating the production SSL drop)
        if call_n == 4:
            raise OSError("SSL connection has been closed unexpectedly")

    with mock.patch.object(CS, "execute_values", side_effect=fake_execute_values):
        try:
            writer.flush()
            raised = False
        except OSError:
            raised = True

    assert raised, "flush() must propagate a mid-batch failure, not swallow it"
    assert conn.commit_count == 1, "only the fully-completed first chunk may be committed"
    assert call_n == 4, "the third chunk must never be attempted once the second chunk fails"


def main():
    tests = [
        test_flush_empty_pending_is_a_noop,
        test_flush_small_batch_is_a_single_chunk,
        test_flush_large_batch_splits_into_multiple_chunks_and_commits,
        test_flush_pairs_change_log_with_its_own_row_chunk,
        test_flush_upsert_sql_still_uses_on_conflict_update,
        test_flush_stops_and_commits_only_completed_chunks_on_mid_batch_failure,
    ]
    failed = 0
    for fn in tests:
        try:
            fn()
            print(f"OK  {fn.__name__}")
        except Exception as exc:
            failed += 1
            print(f"FAIL {fn.__name__}: {exc}")
    if failed:
        raise SystemExit(failed)
    print("ALL UNIFIED BATCH WRITER CHUNKED FLUSH TESTS PASSED")


if __name__ == "__main__":
    main()
