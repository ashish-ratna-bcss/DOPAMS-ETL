# UnifiedBatchWriter chunked-flush() — isolated PostgreSQL validation report

**Status: all 8 scenarios passed. Change remains local/uncommitted pending this review — not deployed.**

## Scope

Validates the chunked-flush fix to `UnifiedBatchWriter.flush()` in
[etl3/merger/current_state.py](etl3/merger/current_state.py), which replaced a single
unbounded `execute_values()` call per entity with 500-row chunks, each followed by
its own `conn.commit()`. Root cause: two production tracebacks
(`psycopg2.OperationalError: SSL connection has been closed unexpectedly`) during
media consolidation, where one dropped connection lost an entire multi-thousand-row
batch.

The six existing mocked unit tests
([etl3/tests/test_unified_batch_writer_chunked_flush.py](etl3/tests/test_unified_batch_writer_chunked_flush.py))
check the writer's own chunking/commit-timing logic in isolation (`execute_values`
itself mocked out, no real database). This report covers what those tests
structurally cannot: real-database behavior under real failure conditions, run
against the **actual** `etl3/merger/current_state.py` module, the **actual**
`etl3/sync/run_lock.py` advisory-lock helper, and the **actual** schema from
`etl3/migrations/001`–`022` (all but three unrelated `be_read.*` reporting-view
migrations, which `UnifiedBatchWriter` never touches and which hit an unrelated
pre-existing cross-migration view-ordering conflict when applied to a database
built in one shot instead of incrementally over time).

## Isolation

- A brand-new PostgreSQL data directory was initialized with `initdb` under a
  scratch path, running as a **standalone, non-service** `postgres.exe` process
  on **port 55432, bound to 127.0.0.1 only** — a different port, different data
  directory, and different process from the machine's existing
  `postgresql-x64-18` Windows service (port 5432), which was never touched,
  queried, or stopped at any point (confirmed running, unaffected, before and
  after this validation).
- Docker Desktop was attempted first but never came up (no process ever started
  in ~8 minutes, no error event logged) — this machine's existing PostgreSQL 18
  binaries (`initdb.exe`, `postgres.exe`, `pg_ctl.exe`) were reused instead to
  stand up the isolated instance, pointed at a fresh, empty data directory.
- The validation code imports `etl3.merger.current_state` and `etl3.sync.run_lock`
  directly. It never imports `etl3.config.settings` or `etl3.db.connections`, so
  `etl3/config/.env` (which points at the real dev/production `dopams_cctns`
  database) was never read, loaded, or touched by any part of this validation.
- The isolated server was stopped and the scratch data directory is disposable;
  nothing from this validation persists outside the throwaway instance.

## Results

| # | Scenario | Result |
|---|----------|--------|
| A | Entity ↔ change_log consistency | **PASS** |
| B | Partial failure during chunk processing | **PASS** |
| C | Real connection loss mid-chunk | **PASS** |
| D | Recovery and retry behavior | **PASS** |
| E | Timestamp-ordering correctness | **PASS** |
| F | Idempotency across repeated executions | **PASS** |
| G | Advisory-lock behavior across internal commits | **PASS** |
| H | Existing callers' transaction assumptions | **PASS** |

### A. Entity and change_log consistency

1,200 fresh `crimes_unified` rows inserted via one chunked `flush()` (3 chunks).
Verified: `crimes_unified` row count, `change_log` row count (2 tracked fields ×
1,200 rows = 2,400, all `initial_observation`), zero orphaned `change_log` rows
(every `unified_id` resolves to a real `crimes_unified.crime_id`), and zero
`crimes_unified` rows missing their `change_log` entries. Chunking changed
nothing about this invariant.

### B. Partial failure during chunk processing

`execute_values` mocked to raise `psycopg2.OperationalError` on chunk 1's upsert
(after chunk 0 already committed for real). Verified via a **separate**
connection: exactly chunk 0's 500 rows and 1,000 change_log entries are
durable; chunk 1 and chunk 2 (700 rows) are completely absent — not partially
written, not duplicated.

### C. Real connection loss mid-chunk

This is the scenario the fix exists for, reproduced for real rather than mocked.
A temporary `BEFORE INSERT` trigger on `crimes_unified` calls `pg_sleep(4)` when a
sentinel row (placed as the first row of chunk 1 by `.add()` call order) is
inserted. While the writer's chunk-1 upsert is blocked inside that sleep, a
second connection polls `pg_stat_activity`, finds the writer's backend `pid`
with an active `INSERT INTO crimes_unified` query, and calls
`pg_terminate_backend()` on it — a genuine, server-killed connection, the same
class of failure as the production `SSL connection has been closed unexpectedly`
error.

`flush()` raised (`server closed the connection unexpectedly`). From a third,
unaffected connection: chunk 0's 500 rows are durably committed; the sentinel and
all of chunk 1/chunk 2 (700 rows) are absent. Exactly the bounded blast radius
the fix is designed to guarantee.

### D. Recovery and retry behavior

Simulating a real restart (the consolidation cursor never advances past a
crashed run, so the next run re-reads the same source observations): a fresh
`UnifiedBatchWriter` on a fresh connection replayed all 1,200 original rows
after scenario C's partial failure. `_load_existing()` correctly saw the 500
surviving rows; `.add()` classified them `unchanged` (identical timestamp and
values) and the other 700 as fresh inserts. Final state: exactly 1,200 rows,
no duplicates, no loss, change_log total exactly 2,400 (1,000 carried over +
1,400 newly logged for the 700 recovered rows) — a spot-checked recovered row's
value matched the original source data exactly.

### E. Timestamp-ordering correctness

An older-timestamped observation carrying a different (wrong) value for an
existing row was correctly rejected — the stored value and `change_log` were
untouched. A newer-timestamped observation with a genuinely new value was
correctly applied, producing new `change_log` entries. Both checks passed
against a real multi-chunk writer instance; chunking did not disturb the
existing stale-write-prevention logic (which lives entirely in `.add()`,
upstream of `flush()`'s chunking).

### F. Idempotency across repeated executions

The same 500-row batch (identical data, identical timestamps) was flushed twice
more against already-populated state. Both repeats reported `inserted=0,
updated=0, unchanged=500`; the real row count and real `change_log` count in the
database were unchanged across both repeats. Safe to retry a full run from
scratch with no side effects beyond wasted work.

### G. Advisory-lock behavior across internal commits

Connection A acquired the real Phase-4 advisory lock
(`etl3.sync.run_lock`, key 874533) and ran a 1,200-row flush producing 3 internal
commits. A second connection's `pg_try_advisory_lock(874533)` correctly failed
*after* those commits had already happened — proving empirically, against a real
server, that `pg_advisory_lock` is session-scoped and unaffected by any number of
intervening commits. After connection A released the lock, connection B
acquired it immediately.

### H. Existing callers' transaction assumptions

Checked both patterns every real caller relies on:

1. Every caller (`media_consolidate.py`, `accused_split.py`, `current_state.py`'s
   own `run_entity()`/`run_v1_accused_grouped()`/`run_v1_arrests()`) calls
   `conn.commit()` immediately after `flush()`. Confirmed this is a harmless
   no-op now that `flush()` has already committed everything itself — no
   exception, no observable side effect.
2. `media_consolidate.py`'s `_record_parent_gap()` writes an uncommitted
   `source_gap_ledger` row *during* the `.add()` loop, before `flush()` is ever
   called. Verified that this row is durably committed together with whichever
   chunk commits first (since both share the same open transaction at that
   point) — and that it survives even when a *later* chunk in the same `flush()`
   call then fails. No gap-ledger entry is lost because of chunking.

## What this does not cover

- `media_consolidate.py`'s one-writer-per-source-system pattern, and
  `accused_split.py`'s two-sequential-writer pattern, were reviewed by code
  reading (both already call `flush()` then `conn.commit()`, covered by H-1)
  but not re-run end-to-end against this isolated schema with their full
  surrounding logic — only `UnifiedBatchWriter` itself was exercised directly.
- Concurrent/multi-process load against the isolated instance was not tested;
  Phase 4's own advisory lock already serializes real consolidation runs, so
  this was judged out of scope for validating the writer change itself.
- The three skipped `be_read.*` view migrations are unrelated to this change
  and were never needed by any scenario here.

## Conclusion

All eight criteria requested — entity/change_log consistency, partial-failure
behavior, real connection loss, recovery/retry, timestamp ordering, idempotency,
advisory-lock behavior, and existing callers' transaction assumptions — passed
against a real, isolated PostgreSQL server, including one scenario that
reproduces the actual production failure mode (a server-killed connection
mid-statement) rather than a mocked approximation of it.

The change in `etl3/merger/current_state.py` remains **local and uncommitted**.
No AI backfill process, Ollama worker, ETL3 cron/flock configuration, or GPU
service was touched at any point during this validation.
