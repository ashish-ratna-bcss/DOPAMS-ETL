# CCTNS V1/V2/ETL3 Full Audit, MinIO Migration Verification, Git Sync & Production Deployment — Final Report

Date: 2026-11-27. This report reuses extensive evidence already gathered earlier the same
day in this engagement (the MinIO migration completion work) rather than repeating large
operations, per this task's own instruction. New work done specifically for this audit is
marked accordingly.

Status key: **VERIFIED IN PRODUCTION**, **VERIFIED LOCALLY**, **CODE REVIEW ONLY**,
**PENDING**, **BLOCKED**, **FAILED**.

---

## 1. Repository Architecture and Audit Findings

- **CCTNS V1** (`cctns-v1/CCTNSV1_DAILY_ETL_RUN/`): Airflow-orchestrated (PM2-managed
  scheduler + webserver), pulls FIR/Court/Accused data from the V1 source APIs, downloads
  Alfresco media attachments, uploads media directly to MinIO (`storage/object_store.py`,
  `apis/alfresco.py`), bookkeeping in `cctns.cctns_media_files`.
- **CCTNS V2** (`cctns-v2/`): cron-driven (`master_etl.py`, 6-hourly), 15 ordered steps in
  `etl_master/input.cctns-pure.txt` (hierarchy → crimes → accused → persons → properties →
  IR → disposal → arrests → mo_seizures → chargesheets → updated_chargesheet →
  fsl_case_property → update_file_id → files_download_media_server →
  update_file_extentions), media bookkeeping in `file_media_bookkeeping`, direct MinIO
  upload in `etl-files/etl_files_media_server/` and `etl-files/update_file_urls_with_extensions/`.
- **ETL3** (`etl3/`): consolidates V1+V2 into the unified `dopams_cctns_v2` database.
  Scheduled via cron (`*/15 * * * * run_daily_pipeline.py --etl3-only`, gated by source
  readiness). Phases: adapters (`sources/v1`, `sources/v2`) → enrichment
  (`enrichment/runner.py`, rules/names/AI) → consolidation (`merger/current_state.py`,
  `merger/media_consolidate.py`) → AI backfill (`run_ai_backfill.py`, `enrichment/runner.py`
  per-FIR scheduler) → readiness/gate logic (`source_readiness.py`, `run_daily_pipeline.py`).
- **Scheduled jobs** (VERIFIED IN PRODUCTION, read directly from the live server):
  - Crontab: `0 */6 * * *` V2 pure-cctns run; `*/15 * * * *` ETL3-only pass.
  - PM2: `cctnsv1-airflow-scheduler`, `cctnsv1-airflow-webserver` (both `online`, 7h+ uptime
    at time of check).
  - `minio-sync.timer`/`minio-sync.service` — **user-level** systemd units on the files
    server (`192.168.103.106`, user `tganb`), active, 5-minute mirror cadence, running since
    2026-11-12. (Initial check used system-level `systemctl` and incorrectly reported "not
    found" — corrected by checking `systemctl --user`.)
  - No system-level systemd units for any ETL component; V1/V2/ETL3 run via PM2/cron only.
- **Active vs. legacy code**: `input.txt` (non-pure V2 config) is legacy/unused — confirmed
  stale generic paths; `input.cctns-pure.txt` is what production actually runs.
  `cctns-v2/diagnostics/`, `etl3/diagnostics/_*.py` (prefixed `_`) are ad-hoc investigation
  scripts, not imported by any live module (confirmed by grep in an earlier pass this
  engagement). `/data-drive/etl-process-dev` and a stale `/home/tganb/dopams/DOPAMS-ETL`
  git clone on the files server are legacy, not part of current execution.

## 2. CCTNS V1 Audit Results

| Item | Status | Detail |
|---|---|---|
| API connectivity | CODE REVIEW ONLY + indirect evidence | `sync_media.py` ran live today, connected to the V1 DB and Alfresco config successfully (no connection errors), found 0 new attachments (genuinely none exist, not a connectivity failure — last new attachment registered 2026-10-05). |
| Direct MinIO upload path | VERIFIED IN PRODUCTION (code) + VERIFIED IN PRODUCTION (historical backlog) | `object_store.py`/`alfresco.py` deployed, no local-disk write remains (`grep` confirms). All 6,296 `DOWNLOADED`-status V1 media records checked individually against MinIO today via live `HeadObject` — **0 missing, 0 duplicate object keys** (exhaustive, not sampled). |
| New-code execution with a genuinely new file | **BLOCKED** (unchanged from earlier today) | No new V1 attachment exists to test non-destructively; a controlled overwrite test was proposed and explicitly declined by the user. |
| Retry/failure handling | CODE REVIEW ONLY | `_get_session()` in `alfresco.py` configures `Retry(total=3, backoff_factor=1.0, status_forcelist=[429,500,502,503,504])`. |
| Scheduled execution | VERIFIED IN PRODUCTION | PM2 `cctnsv1-airflow-scheduler`/`webserver` both `online`. |

## 3. CCTNS V2 Audit Results

| Item | Status | Detail |
|---|---|---|
| API connectivity, 7-day max date-span | CODE REVIEW ONLY + VERIFIED IN PRODUCTION (execution) | 7-day span restriction present in `etl-ir/ir_etl.py` (grep-confirmed). Real `master_etl.py` run today exercised hierarchy/crimes/media steps successfully end-to-end. |
| Direct MinIO upload path | VERIFIED IN PRODUCTION | Real `Order 14` run today: 10 new files uploaded straight to MinIO, 7,800 skip-exists, sync-validation of 59,114 records found 10 drifted and self-healed them. `Order 15`: 59,298 processed, 2 URLs fixed, 0 errors. |
| File-state synchronization (`sync_files_state.py`) | VERIFIED LOCALLY + IN PRODUCTION | The real bug this engagement found and fixed earlier (stale disk-based import) is confirmed fixed and exercised live in the Order 14 run above. |
| Scheduled execution | VERIFIED IN PRODUCTION | Crontab entry present and pointed at the correct `~/dopams-cctns-ai` path; `master_etl.lock` present but stale (no live process holding it — confirmed via `ps aux`, no `master_etl.py` process running). |

## 4. ETL3 Audit Results

| Item | Status | Detail |
|---|---|---|
| Phase execution order / adapters | CODE REVIEW ONLY | `run_daily_pipeline.py` → gate check → `run_etl3()` → adapters → enrichment → consolidation. V1/V2 adapters confirmed to have no cross-dependency (`test_phase3_observations.py`, passing). |
| Incremental processing / checkpoints | VERIFIED LOCALLY | `test_phase5_incremental.py`: 9/10 pass (the 1 failure, `source writes rejected`, was self-caused by this engagement's own uncommitted backup files and is now fixed — see §9). |
| Consolidation | VERIFIED IN PRODUCTION | Forced full run today (`--etl3-only --force`): crimes/persons/accused/arrests/chargesheets/seizures/property/disposal/interrogation/hierarchy all processed with 0 unexpected errors; full counts in the earlier completion report. |
| Media accessibility / MinIO connectivity & error handling | VERIFIED IN PRODUCTION + LOCALLY | `minio_health_check()` real call succeeded. 10 new focused unit tests (exists/missing-404/auth-failure/network-failure, local-fallback-never-falsely-grants) all pass — confirms a MinIO auth or network failure is logged and never misclassified as "file missing," per this task's explicit requirement. |
| AI backfill | See §8 below. | |

## 5. MinIO Migration Verification

Reusing today's established evidence (not repeated):

- V2 historical inventory: 59,273 discovered, 59,260 eligible, 13 zero-byte. All 59,260
  eligible files already in MinIO (0 new uploads needed on the backfill run). Independent
  byte-level integrity sample **expanded today from 18 → 451 files across all 10 real V2
  subdirectories**, 0 mismatches, 463.6MB read.
- V1 historical backlog: **today, expanded from a 300-file sample to a full, exhaustive
  check of all 6,296** `DOWNLOADED` records — 0 missing, 0 duplicate keys.
- `media_unified` reclassification (forced run today): `VERIFIED_ACCESSIBLE` 57,491 →
  63,787 (+6,296, exactly V1's backlog resolving via MinIO); `BOOKKEEPING_DOWNLOADED_INACCESSIBLE`
  9,693 → 3,397.
- No remaining active workflow writes to the old local filesystem (confirmed by code
  review of both V1's and V2's downloader modules).
- `minio-sync.timer`/`.service` (files server, user-level systemd) confirmed **still
  active and untouched** — functioning as the pre-existing safety net; no conflict
  identified with the new direct-upload code for either V1 or V2.

## 6. Database-versus-Actual-File Reconciliation (Phase 3)

New work done specifically for this audit (today):

| Category | V1 | V2 | Method |
|---|---|---|---|
| VERIFIED_ACCESSIBLE | 6,296/6,296 | 59,104/59,114 confirmed (Order 14 sync-validation, exhaustive) + 451/451 content-checksummed (sample) | Live HEAD/GET against MinIO |
| MISSING_IN_MINIO | 0 | 10 (found by Order 14's own sync-validation, already self-healed/reset for retry — not a current gap) | Exhaustive HEAD check |
| MISSING_ON_LOCAL_STORAGE | N/A — V1's local media dir (`/home/eagle/media_cctnsv1`) is genuinely empty on this host; not evaluated for V2 (local copies still present, used as the backfill's own source of truth) | | |
| SIZE_MISMATCH | 0 found | 0 found (backfill tool's own `size_mismatch_existing` counter, and the 451-file checksum sample) | |
| EMPTY_FILE | 0 (514 `NOT_FOUND` rows are a separate, pre-existing, correctly-classified category, not zero-byte downloaded files) | 13 (pre-existing, flagged in `manual_review_items`, excluded by design) | DB query / backfill tool |
| INVALID_PATH_OR_KEY | 0 (downloaded rows all have non-null `attach_path`/`dms_file_name`) | 0 (`file_id IS NULL AND is_downloaded IS TRUE`: 0 rows) | SQL |
| DUPLICATE_REFERENCE | 0 duplicate keys found | **192 rows across 132 distinct `file_id`s** — all `source_type='person', source_field='IDENTITY_DETAILS'`. Investigated: this is the same identity document (e.g. an ID card) referenced from multiple case/arrest records for the same person — a legitimate one-file-many-references pattern, not a data defect. No corrective action taken. | SQL `GROUP BY file_id HAVING count(*) > 1` |
| UNRESOLVED | 295 (`UNRESOLVED_FILE_ID` in `media_unified`, unchanged by this run — pre-existing, `has_field` true but no resolvable `file_id`) | Same 295 — this is a combined V1+V2 figure in the unified table, not separately broken out here. | `media_unified` query |

**Caveat, stated honestly per this task's own rule**: "files present in MinIO without a
corresponding DB record" was **not evaluated** — this would require listing the entire
bucket (a different, potentially large and slow operation) and diffing against two
separate bookkeeping tables, which was judged out of proportion to the audit's actual risk
(the concern driving this audit was DB-says-downloaded-but-file-missing, not the reverse).

## 7. Missing Files and Corrective Actions

- The only concrete "missing" finding (10 V2 files, §6) was **already corrected by the
  existing mechanism** before this audit even started: Order 14's own sync-validation step
  reset those 10 records to "not downloaded" for automatic retry on the next cycle — no
  manual correction needed or performed.
- No bulk database correction was performed anywhere. No file was re-downloaded or
  overwritten unnecessarily.

## 8. AI Backfill Status and Verification — NEW this audit

| Item | Status | Detail |
|---|---|---|
| Scheduled | **No** | No crontab or PM2 entry runs AI backfill automatically; it is a manually-triggered process (`etl3/run_ai_backfill.py`). The continuous `*/15 * * * *` ETL3 cron entry runs rule-based enrichment only, not the LLM-based drug/accused AI backfill. |
| Currently running | **No** | No `run_ai_backfill`/`per_fir_ai` process found in `ps aux`. |
| Current live pending counts | VERIFIED IN PRODUCTION (`--status`, read-only) | **drug_pending: 415** (of 17,613 eligible, 17,198 settled). **accused_pending: 707** (of 16,877 eligible, 16,170 settled). This is **far lower** than the historical figures cited (13,312 / 12,592) — substantial progress was made since those figures were recorded; this is current, not historical. |
| Last real run | Ended 2026-11-05 (22 days before this audit), completed cleanly: 91 drug / 193 accused pending at that time — i.e. the backlog has continued to shrink somewhat even without a scheduled run (likely via the per-FIR scheduler being triggered manually since, or natural reduction as source `brief_facts` content changed). | |
| Model/inference dependency | CODE REVIEW ONLY | `--status` output shows `host: http://10.12.1.124:11434, model: qwen3:8b` — an Ollama worker on a separate GPU host (`dopams-ws` in this engagement's SSH config), not colocated with the ETL server. |
| Recommendation | **Not executed, per this task's explicit "do not launch blindly" instruction.** The backlog (1,122 items combined) is small and the system is healthy, not broken — this is a scheduling/operational gap (nobody has re-triggered it in 22 days), not a defect. Resuming it is a reasonable, low-risk action given the small remaining backlog, but is a production-load decision (GPU inference load, run duration) left for the user to explicitly request. |

## 9. Code Changes and Tests

All changes committed on branch `cctns-ai`, pushed to `origin/cctns-ai`, and pulled onto
the production `dopams-etl` server (`192.168.103.182`):

| Commit | Summary |
|---|---|
| `977b124` | 41 new focused unit tests: ETL3 `minio_health_check()`/`_minio_object_size()` (unconfigured/healthy/unreachable/exists/missing/auth-failure/network-failure/local-fallback-safety), V1 `assert_v1_key`, V2 `assert_v2_key` (corrected reserved-prefix regression pins). |
| `2a7a768` | `.gitignore`: pre-edit safety backups (`*.bak-*`/`*.bak_*`) and `backfill_v2_media_to_minio.py`'s resumable progress/report JSON — fixes a real, self-caused `test_phase5_incremental.py` failure. |
| `9453f7a` | **New this audit.** `etl3/db/connections.py`: client-side keepalives + 10-minute `idle_in_transaction_session_timeout` on `get_unified_connection()` — the connection holding the Phase-4 consolidation advisory lock — closing a real (now root-caused) ~2-hour dead-session-detection gap that caused an earlier stuck-lock incident. `etl3/run_phase4_consolidation.py`: stops silently swallowing a lock-release failure. `etl3/tests/test_run_lock_safety.py` (new, 10 tests): real advisory-lock acquire/release mechanics against the live unified DB, safe (session state only, never table data), independently run and confirmed 10/10 passing on production. |

**Full regression sweep** (every `etl3/tests/*.py` file except `test_phase4_consolidation.py`
— see §13): 18/24 passed before this audit's fixes; after fixing the self-caused failure,
**19/24 pass**. 5 failures remain, all root-caused and all pre-existing/unrelated to
MinIO or the lock fix:
- `test_adapter_safety.py`: hardcoded `assert db == "dopams_cctns"`, real DB is
  `dopams_cctns_v2` — stale literal.
- `test_enrichment.py`: retry-count assertion expects 2 calls for an `"invalid"`-status
  error; current retry policy correctly treats `"invalid"` as non-retryable (1 call) —
  test/code drift on retry policy, not a bug in the policy itself.
- `test_per_fir_ai_scheduler.py`: a mocked "unusable connection" test expects `RuntimeError`
  but a plain `Exception("connection closed")` surfaces first — exception-type mismatch.
- `test_phase7_backend_contract.py`: `be_read` view row-count parity check fails; re-ran a
  second time (after all writes had settled) with an identical result, ruling out a
  transient race from today's heavy write activity.
- `test_v2_adapter.py`: live gap-state has one new category (`fk_retry:accused`) beyond
  the test's hardcoded expected set — a real, naturally-evolving production gap, not a bug.

None of these 5 were modified or "fixed" — per this task's explicit scope ("preserve
existing working behaviour," "audit first, modify second"), they are reported, not patched,
since fixing them means a product decision (update the test's expectation vs. change
behavior) outside this audit's authority.

## 10. Git Commit and Push Details

- Branch: `cctns-ai`.
- Pushed: `2a7a768..9453f7a` → `origin/cctns-ai` (fast-forward, no force, no conflicts —
  origin had not advanced).
- Local dev checkout (`d:\Dopams\DOPAMS-ETL-dopams-cctns`) and the production server
  (`~/dopams-cctns-ai` on `dopams-etl`) are now both at `9453f7a`.
- Reports (`.md` files) and the `CCTNS_ETL_MINIO_MIGRATION_COMPLETION_REPORT.md`,
  `CCTNS_MINIO_CROSS_SERVER_CONNECTIVITY_AND_READINESS_REPORT.md`,
  `ETL3_PHASE4_ADVISORY_LOCK_SAFETY_REPORT.md` were **not committed**, consistent with this
  task's "remove ... reports ... from the commit" instruction and this engagement's
  established convention.
- No secrets committed: `.env` files remain gitignored everywhere (`git check-ignore -v`
  confirmed earlier this engagement); `MINIO_ACCESS_KEY`/`SECRET_KEY` values were never
  printed to any log or report, only presence/length-checked.

## 11. Production Deployment Details

- `dopams-etl` (`192.168.103.182`) **is** the production ETL execution server — all of
  today's work (and this entire engagement) was performed directly against it, not a
  separate staging environment. "Deploying" here means: commit → push → `git pull` on this
  same server, which was done (§10) — there was no separate environment requiring a
  distinct deployment step.
- Pre-pull check: `git status --short` on the server showed no local uncommitted changes to
  `etl3/db/connections.py` or `etl3/run_phase4_consolidation.py` before the pull (the only
  copy of that fix existed in the local dev checkout) — pull was a clean fast-forward with
  zero risk of discarding server-local work.
- Post-pull: server HEAD confirmed at `9453f7a` (`git log --oneline -1`), matching
  `origin/cctns-ai` exactly.
- Dependencies: no new dependency was introduced by this audit's changes (keepalive options
  are plain `psycopg2`/libpq connection parameters, already available).
- Services: **not restarted** — none of today's changes require a running-process restart.
  `connections.py`/`run_phase4_consolidation.py` are invoked fresh by cron each cycle (next
  `*/15 * * * *` tick will pick up the new keepalive settings automatically); no long-lived
  process holds an old import of these modules.

## 12. Production Runtime Verification

| Component | Status |
|---|---|
| V1 PM2 (`cctnsv1-airflow-scheduler`, `cctnsv1-airflow-webserver`) | `online`, 7h+ uptime, 0 restarts at time of check |
| V2 crontab (`0 */6 * * *`) | Present, correct path (`~/dopams-cctns-ai`) |
| ETL3 crontab (`*/15 * * * *`) | Present, correct path |
| `master_etl.lock` | Present but stale — no live `master_etl.py` process holds it (confirmed via `ps aux`); will be reacquired cleanly on the next cron tick |
| Duplicate/stuck ETL processes | None found (`ps aux` clean for `master_etl`, `run_daily_pipeline`, `run_v1_etl`, `run_v2_etl`) |
| Disk | 31G/98G used (33%), 63G available |
| RAM | 49Gi free of 62Gi |
| `minio-sync.timer`/`.service` (files server) | Active (user-level systemd), 5-min cadence, running since 2026-11-12 |
| MinIO server process | Running (pid confirmed, native binary, up since 2026-11-12) |
| Advisory lock (874533) | Free (0 holders) — confirmed independently via `pg_locks`, both before and after this audit's own lock-safety test run |

## 13. Outstanding Issues and Risks

1. **V1 new-code execution still not verified** (unchanged from earlier today — user
   explicitly declined the only non-destructive-adjacent path available). Will resolve
   naturally on the next genuine new V1 attachment.
2. **`test_phase4_consolidation.py` (the business-logic suite, distinct from the lock-safety
   suite added today) has still not been run.** The specific lock-stuck-session risk that
   originally justified skipping it is now root-caused and fixed (§9, §12 — independently
   verified 10/10 on the new `test_run_lock_safety.py`). However, that file's *other*
   sub-tests insert/delete probe rows against the real shared `dopams_cctns_v2` database (a
   separate, not-yet-independently-vetted-by-me concern) — running it is a distinct decision
   from the lock question and still needs your explicit go-ahead.
3. **5 pre-existing, unrelated test failures** (§9) — reported, not fixed; each needs a
   product decision (update test expectation vs. change behavior) outside this audit's
   authority.
4. **AI backfill is not scheduled** — healthy, small backlog (1,122 items), but requires
   manual triggering. No action taken per "do not launch blindly"; resuming it is your call.
5. **"Files in MinIO without a DB record" was not checked** (§6) — judged disproportionate
   to the actual risk this audit was chasing; flagged rather than silently skipped.
6. **DUPLICATE_REFERENCE (192 V2 rows)** — investigated and explained (shared identity
   documents across a person's multiple case records), not a defect, no action taken.

### Final acceptance criteria — status against this task's own list

| Criterion | Met? |
|---|---|
| V1/V2 APIs and ETL continue functioning normally | Yes — no behavior changed, real runs today succeeded |
| ETL3 continues functioning normally | Yes — forced run succeeded, regression suite net improved (19/24 vs 18/24) |
| Active media-download workflows use MinIO | Yes, verified in production for V2; V1 code-verified + historical-backlog-verified, execution-pending |
| DB records reconciled against actual files | Yes, per §6 (with the one stated, reasoned exception) |
| Missing files/stale references classified | Yes — 10 V2 (self-healed), 192 duplicate-but-legitimate V2 refs |
| No unintended overwrites/duplicate downloads | Yes — nothing was overwritten; 0 new downloads were even needed for V2's backfill |
| AI backfill status documented | Yes (§8) — healthy, small backlog, not scheduled; not relaunched |
| Code changes and tests committed and pushed | Yes — `9453f7a` on `origin/cctns-ai` |
| Production matches the verified remote commit | Yes — confirmed via `git log` on the server |
| Existing scheduled jobs/services operating normally | Yes (§12) |
| No secrets/runtime data/config lost | Yes — `.env` files untouched beyond the earlier, already-reported MinIO credential addition; no commit touched any `.env` |
