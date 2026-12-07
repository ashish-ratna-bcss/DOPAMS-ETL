# ETL-3 Phase-4 Consolidation Advisory Lock Safety Report

Date: 2026-11-27. All findings below were independently verified against the real infrastructure (direct SSH inspection of the real Postgres host, real `pg_locks`/`pg_stat_activity` queries, and a real — non-destructive — regression test run against the live unified database), not assumed or taken from documentation alone.

## 1. Original incident summary

Earlier in this engagement, a PostgreSQL session-level advisory lock (key `874533`, defined in `etl3/sync/run_lock.py`, used to serialize ETL-3 consolidation runs) was found held against the shared unified database after a prior test/run session. A later check (`check_lock_status.py`) found the lock already free again, i.e. it had resolved on its own without any manual intervention. This report investigates why that could happen and whether it can recur.

## 2. Current database lock state — VERIFIED

Checked directly via `psql` on the real Postgres host (`192.168.103.106`, database `dopams_cctns_v2`), both before and after all work in this report:

```
advisory_locks: 0
etl3_sessions:  0
```

No advisory lock of any kind, and no `etl3_*`-named session, is currently held. This matches the task's premise that the lock is "currently released."

## 3. Actual pooler identification and mode — VERIFIED (no pooler exists)

The task asked whether the connection passes through a pooler at `192.168.103.182`. This was checked, not assumed:

- `etl3/config/.env` — both in this dev checkout and on the real ETL execution server (`192.168.103.182`, confirmed by reading the file there directly) — sets `UNIFIED_PG_HOST=192.168.103.106`, `UNIFIED_PG_PORT=5432`. There is no pooler host/port configured anywhere.
- On `192.168.103.106` itself: `ss -ltnp` shows port 5432 bound directly by `postgres`. `ps aux` shows only native PostgreSQL 16 processes (`postgres: 16/main: ...`) — no `pgbouncer`, `pgcat`, or any other pooler process exists on this host at all.
- Every backend process title shows the real distinct client `ip:port` of its own connection (e.g. `dopams_bcss cctns_v1 192.168.103.182(53314) idle`, `dev_dopamas dopams_cctns_v2 10.12.1.144(52503) idle`) — this is PostgreSQL's own per-connection process model (one native backend process per TCP connection). A transaction/session-pooling proxy would instead show far fewer backend processes than client connections, each one serving many different clients' queries over time. That is not what is observed.

**Conclusion: there is no pooler anywhere in this path. Every connection, from every host, including `192.168.103.182`, is a direct, dedicated PostgreSQL connection.** The task's "Option B: dedicated direct connection that bypasses pooling" therefore does not apply as a fix — the connection was already direct. No pooler compatibility claim is made anywhere in this report, per the task's explicit instruction, because there is nothing to be compatible with.

## 4. Lock acquisition and release code path — VERIFIED (read directly from source)

`etl3/sync/run_lock.py`:
```python
LOCK_KEY = 874533

def acquire(conn) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
        return bool(cur.fetchone()[0])

def release(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
```
- Uses `pg_try_advisory_lock` (non-blocking) — never queues, never deadlocks waiting for the lock.
- **Session-scoped**, not transaction-scoped (`pg_advisory_xact_lock` is not used).

Only two call sites exist in the entire repo (confirmed by grep): `etl3/run_phase4_consolidation.py` (`run_with_run_log()`) and `etl3/run_media_consolidation.py` (`main()`). Both:
1. Open one connection via `connections.get_unified_connection()`.
2. `acquire(conn)` — raise `ConcurrentRunError` if it returns `False` (another run holds it).
3. Run the real consolidation work, which **commits many times** across the run (once per entity: crimes, persons, accused, arrests, chargesheets, seizures, media, enrichment, identity-linking, etc. — confirmed in `_consolidate()`, `etl3/run_phase4_consolidation.py` lines 155-344).
4. `finally: release(conn)` (with a rollback+retry in `run_phase4_consolidation.py`'s case).
5. An outer `finally: conn.close()`.

**Why the lock must be session-scoped, not transaction-scoped**: the protected work spans many separate transactions by design (so a crash mid-run doesn't lose already-committed progress — this is exactly what `test_crash_restart_recovery_on_unified_write` in `test_phase4_consolidation.py` verifies). A transaction-scoped `pg_advisory_xact_lock` would release at the *first* `conn.commit()`, after processing only the `crimes` entity, and let a second run start concurrently on everything after that — defeating "one consolidation run at a time." **Option A (transaction-level lock) is therefore ruled out by the code's own actual transaction structure, not by preference.**

## 5. Root cause — VERIFIED

The acquire/release logic itself is correctly structured (`try`/`finally` on both call sites; the lock is always attempted to be released before the connection closes; the connection close itself is a second, independent safety net). This is **not a logic bug**.

The real failure mode is specific to what happens when the Python process holding the lock dies **without a clean TCP close** (hard kill, OOM, crashed terminal, dropped network link — anything that doesn't let Python's `finally` blocks run, or that kills the TCP session without a FIN/RST reaching the server):

- Checked directly on the real Postgres server: `tcp_keepalives_idle = 7200` (**2 hours**), `tcp_keepalives_interval = 75`, `tcp_keepalives_count = 9` (so, worst case, up to ~2 hours 11 minutes before the server's own keepalive probing notices a dead TCP peer and reaps the orphaned backend).
- `get_unified_connection()` — the connection that holds this very lock — set **no** client-side keepalive overrides and no `idle_in_transaction_session_timeout` before this fix, unlike `get_v1_source_connection()`/`get_v2_source_connection()`, which at least set a 5-minute `statement_timeout`.

So: a process holding the lock that dies uncleanly can leave the session advisory lock looking "stuck" to every other caller for up to ~2 hours, purely because the server hasn't yet noticed the TCP peer is gone — not because the lock logic failed to try to release it. This is fully consistent with the original incident "resolving on its own" with no code change: the zombie session was eventually reaped by the server's keepalive timeout, and the lock cleared itself.

A secondary, smaller defect was also found while tracing this path: in `run_phase4_consolidation.py`'s `run_with_run_log()`, if `release(conn)` fails *and* the rollback+retry also fails, the exception was silently swallowed (`except Exception: pass`) with no logging at all — violating "cleanup failures must be logged clearly" / "do not silently suppress lock-release failures."

## 6. Files modified

1. **`etl3/db/connections.py`** — `get_unified_connection()`: added `keepalives=1, keepalives_idle=20, keepalives_interval=10, keepalives_count=3` (client-side libpq overrides, apply to this connection only) and `options="-c idle_in_transaction_session_timeout=600000"` (10 minutes). This shrinks the "dead client, server hasn't noticed yet" window from up to ~2 hours down to well under a minute, without changing the lock's semantics at all.
2. **`etl3/run_phase4_consolidation.py`** — `run_with_run_log()`: the double-failure branch of the release `finally` now logs the failure clearly (`logger.error(..., exc_info=True)`) instead of silently swallowing it with `pass`. Added `LOCK_KEY` to the existing `run_lock` import and a module-level `logger`.
3. **`etl3/tests/test_run_lock_safety.py`** (new) — focused regression suite, described below.

No ETL business logic, no table schema, and no existing test file were changed. `minio-sync.timer` was not touched (unrelated to this task, and explicitly off-limits per the constraints anyway).

## 7. Selected fix and reasoning

- **Option A (transaction-level lock): rejected.** The protected work genuinely spans multiple transactions (verified from source, section 4); a transaction-scoped lock would stop protecting after the first commit.
- **Option B (dedicated direct connection bypassing pooling): not applicable.** There is no pooler anywhere in this infrastructure (verified, section 3). The connection was already direct and dedicated. The *spirit* of Option B — make sure the lock-holding session is a real, singular, controllable backend — is already true; what was missing was making that backend's death detectable quickly, which is what the keepalive change does.
- **Option C (dedicated test database): not needed for this specific concern.** `pg_advisory_lock`/`pg_advisory_unlock` are pure session state — they never touch any table — so testing lock *mechanics* against the real database is non-destructive and does not require a separate database. (A separate test database would still be worth having for the *business-logic* Phase-4 tests in `test_phase4_consolidation.py`, which do insert/delete probe rows in some cases, but that is out of scope for the advisory-lock question this task asked about, and that file was intentionally left untouched and unrun per the constraints.)

This is the least invasive fix consistent with the actual evidence: tighten the one connection that holds the lock so a dead holder is detected in seconds, and stop silently swallowing a genuine double cleanup failure.

## 8. Regression tests added

`etl3/tests/test_run_lock_safety.py`, 10 tests, run with real connections against the live unified database (safe — no table writes anywhere in this file):

| # | Test | Covers |
|---|------|--------|
| 1 | `test_successful_acquire_and_release` | Baseline acquire/release round trip, confirmed via `pg_locks` |
| 2 | `test_lock_already_held_by_another_session` | A second session correctly gets `False`, attributed to the holder's real backend pid |
| 3 | `test_exception_during_protected_operation_still_releases` | A raised exception (real `UndefinedTable` error) still allows release afterward |
| 4 | `test_rollback_during_protected_operation_still_releases` | Explicit rollback mid-protected-work does not block release |
| 5 | `test_explicit_release_frees_lock_for_new_session` | A second session can acquire immediately after explicit release |
| 6 | `test_connection_closure_without_explicit_release_still_frees_lock` | A *cooperating* `close()` (clean TCP close) frees the lock promptly even with no explicit unlock call |
| 7 | `test_failed_acquisition_does_not_block_or_raise` | `pg_try_advisory_lock` returns `False` immediately (<2s), never blocks |
| 8 | `test_repeated_execution_does_not_accumulate_locks` | 10 clean acquire/release cycles leave zero lock holders |
| 9 | `test_real_lock_key_is_currently_free_then_exercised_safely` | Confirms the *real* production key (874533) is free before touching it, exercises it once, confirms free again — never masks a real production run |
| 10 | `test_unified_connection_keepalive_options_applied` | Confirms the new keepalive/timeout settings are genuinely active on the connection (via `get_dsn_parameters()` and `SHOW idle_in_transaction_session_timeout`), not just present in source |

**What this suite deliberately does *not* claim to cover**: test 6 only proves the *cooperating*-close case (clean TCP close, server notices immediately). It cannot reproduce the original incident's actual failure mode — a connection that vanishes *without* a clean TCP close (hard kill, severed network link) — because a cooperating test client cannot make itself look like that from the inside. That failure mode is exactly why the keepalive hardening in section 7 matters: it does not rely on the client cooperating at all; it makes the *server* notice a silent death fast, which is the only lever available for a truly uncooperative failure.

## 9. Repeated execution results — VERIFIED

Ran the full 10-test suite **5 times in a row** against the live unified database:

```
run 1: All advisory-lock safety tests passed.
run 2: All advisory-lock safety tests passed.
run 3: All advisory-lock safety tests passed.
run 4: All advisory-lock safety tests passed.
run 5: All advisory-lock safety tests passed.
```

## 10. Lock cleanup evidence — VERIFIED independently of the test's own assertions

After all 5 runs, queried the real server directly (not through the test harness):

```sql
SELECT 'advisory_locks', count(*) FROM pg_locks WHERE locktype='advisory'       -- 0
UNION ALL
SELECT 'etl3_sessions', count(*) FROM pg_stat_activity WHERE application_name LIKE 'etl3%';  -- 0
```

Both zero. No lock holder, no lingering session, from 50 total acquire/release cycles across 5 runs.

## 11. Shared database safety assessment

- The lock acquire/release code path is correct for the multi-transaction work it protects (Option A ruled out by evidence, not preference).
- No pooler exists anywhere in the path (Option B's premise does not apply; verified on the real Postgres host's process list).
- The one real gap — a slow (~2 hour) server-side detection window for an uncleanly-dead lock holder — is now closed to well under a minute via client-side keepalive overrides on the specific connection that holds the lock, verified as actually applied (test 10).
- A secondary silent-failure-swallowing defect in the cleanup path is fixed to log clearly instead.
- 50 real, repeated acquire/release cycles against the live database left zero residue, confirmed independently via direct SQL, not just the test's own exit code.

**Remaining, honestly-stated limitation**: the true "uncooperative death" scenario (hard kill / severed network) was not and cannot be directly reproduced by a cooperating test client; the fix for it (keepalive hardening) is evidence-based (the 7200s default was directly confirmed on the server) but its *effect on that exact scenario* is inferred from PostgreSQL's documented keepalive behavior, not reproduced end-to-end in this report.

## 12. Is Phase-4 safe to execute?

For the specific concern this task raised — **advisory lock safety** — yes: the lock mechanism is now demonstrated to acquire and release reliably, including across exceptions and rollbacks, repeatably, with independent verification of zero residue, and the one real root-cause gap (slow dead-session detection) is closed.

This report does **not** itself run `etl3/tests/test_phase4_consolidation.py` or `etl3/run_phase4_consolidation.py` against the shared database — per the task's explicit gate, that requires separate, explicit approval, and nothing in this investigation substitutes for it. The business-logic content of `test_phase4_consolidation.py` (identity-matching correctness, idempotency of real consolidation, etc.) is unrelated to the lock-safety question and was not evaluated here.
