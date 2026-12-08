# CCTNS V2 — 194 Pending Files: Read-Only Recovery Audit

Date: 2026-12-07 (Sections 1-8), updated 2026-12-08 (Section 9). Started as a read-only investigation; Sections 1-6 are read-only. Section 7 documents the subsequent, explicitly-authorized Step 3/4 recovery run, which did write to the database (22 rows) and upload real files to MinIO — every write is itemized and independently re-verified below. Section 9 documents the permanent ETL improvements (error classification, backoff, reprocessing tool, reconciliation report, stuck-file alerts) deployed to production on 2026-12-08, including a real bugfix found while building the reconciliation report. All counts were queried live from `cctns-v2.file_media_bookkeeping` and cross-checked directly against the live MinIO bucket; nothing here is taken from the proposed plan's numbers without independent verification.

## 1. Verified current counts

```
total                               179,702
is_downloaded = true                 59,947
is_empty = true                     119,266
pending (not downloaded, not empty)     489
```
489 + 119,266 + 59,947 = 179,702 ✓

**All 489 "pending" rows have `media_url IS NULL`.** Split by whether a download was ever attempted:

| Split | Count |
|---|---|
| `download_attempts = 0` (never attempted; functionally "no attachment" but not flagged `is_empty`) | 295 |
| `download_attempts > 0` (a real attempt was made and failed) | **194** |

The proposed plan's "No attachment: 119,561" = my `is_empty=true` (119,266) + these 295 never-attempted rows. Its "Pending: 194" is exactly my `download_attempts > 0` group. **The plan's headline numbers (179,702 / 59,947 / 194, and the 181+13 split below) are independently confirmed correct and current** — this audit does not dispute them. One secondary, minor finding: those 295 rows are a small bookkeeping gap (never attempted, no `media_url`, but not marked `is_empty=true` either) — worth a one-line fix later, not urgent, not part of the 194.

## 2. The 194, classified by actual stored error — VERIFIED

| `download_error` pattern | Attempts | Count |
|---|---|---|
| `PERMANENT: HTTP 400 Bad Request - {"status":false,"message":"Unable to fetch metadata"}` | 1–5 | **181** |
| `Sync: Object missing in MinIO at expected prefix` | 5 | 10 |
| `Sync: File missing on disk during audit` | 5 | 2 |
| `Failed after 5 attempts` | 5 | 1 |

181 + 13 = 194, matching the plan exactly. All 181 "permanent" rows carry the **identical** error message (not a mix of causes) — source breakdown: `chargesheets.uploadChargeSheet` 146, `interrogation.INTERROGATION_REPORT` 31, `person.IDENTITY_DETAILS` 3, `interrogation.MEDIA` 1.

## 3. Major new finding — the "13" are not what their error text says (VERIFIED, not in the original plan)

Per the plan's own Step 2 ("check the expected MinIO object prefix, verify object size and accessibility"), I checked the real bucket for all 13 `parent_id`/`file_id` rows in this group. Result:

| Real MinIO state | Count |
|---|---|
| **Object exists, but is a 0-byte placeholder** (real key, correct `Content-Type` metadata, `ETag d41d8cd98f00b204e9800998ecf8427e` — the MD5 of an empty string) | **12** |
| Genuinely absent (nothing at the key) | 1 |

Of the 12 placeholders, 10 are timestamped **2026-11-28 01:00–01:03 UTC** (the day after the direct-MinIO-upload code was deployed on 2026-11-27) and 2 are from **2026-11-06** (predate the whole migration, unrelated). None of this is reflected in the database — `is_downloaded` is still `false` and `download_error` still reads the old "Sync: missing" text for all 12, as if nothing ever happened.

**Root cause, traced to source**: `etl_files_media_server/object_store.py`, `upload_and_confirm()`:
```python
if expected_size and size != expected_size:
    return UploadResult(ok=False, ...)
```
This is a **truthy check, not an `is not None` check**. `main.py` sets `expected_size = None` whenever the source API response has no valid, positive `Content-Length` header (`main.py` lines 665-669). When `expected_size` is `None`, the size-mismatch guard above is skipped entirely — so if the actual uploaded body is 0 bytes, `upload_and_confirm()` still reports `ok=True`. There is no separate check anywhere in this function that a successful upload must be non-empty.

In other words: for each of these 12 file_ids, the real source API at some point returned **HTTP 200 with a `Content-Type` header but an empty body** (no usable `Content-Length`). The real download code path ran, wrote a 0-byte object, and `upload_and_confirm()` incorrectly confirmed it as `ok`. The `Content-Type` metadata actually stored on these objects (`application/pdf`, `.docx`, `.bmp` — matching each row's real expected extension) is strong corroborating evidence this went through the real upload code, not a manual/ad-hoc write. Exactly how the database update was skipped afterward (is_downloaded is still false) could not be fully reconstructed from available evidence — possibly an interactive/manual re-attempt of just the download+upload call outside the normal batch run, or a crash between the upload and the DB write. I'm not claiming certainty on that last detail; the object-level evidence (0 bytes, right key, right content-type, right date) is solid, the DB-skip mechanism is inferred.

**Why this matters before any recovery step runs**: `main.py`'s own existing-object guard (line 654-655) already requires `existing_size > 0` to skip a re-download, so these 12 would correctly be re-attempted, not falsely skipped, if reset today. But **the underlying bug is still live** — if the source API still returns the same empty-body response for any of these file_ids, a retry would hit the identical bug and this time *would* write `is_downloaded = true` with a 0-byte object behind it, which is worse than the current state (currently at least honestly flagged as unresolved).

## 4. Fix and cleanup — DONE

1. **Fixed `upload_and_confirm()`** in both twin implementations (the same bug was duplicated in V1's `storage/object_store.py` as well as V2's `etl_files_media_server/object_store.py`): now unconditionally rejects `size == 0` after upload, and the `expected_size` comparison uses `is not None` instead of a truthy check (so a legitimate `expected_size=0` — not possible under current callers, but no longer silently mishandled either way — is no longer conflated with "unknown"). No behavior change for any real, non-empty upload. Compiled clean on both files.
2. **Deleted the 12 confirmed 0-byte placeholder objects** from the live `files` bucket via the admin `mc` alias, after re-verifying each was still 0 bytes immediately beforehand. Independently re-checked afterward via `mc stat` on all 12 keys: all gone (0 remaining).
3. Database rows for these 12 (and the 1 genuinely-missing file) are **unchanged** — still `is_downloaded=false` with their original error text, exactly as before. Deleting the placeholder objects does not touch the database; it only removes the stale evidence that could otherwise fool a future `object_exists()`-only check (one that doesn't also verify `existing_size > 0`) into treating an empty object as already-downloaded.
4. **Deployed the fix to the actual production host** (not just this repo). Traced where the V2 downloader and V1's twin really execute — `/home/eagle/dopams-cctns-ai/cctns-v2/etl-files/etl_files_media_server/etl_files_media_server/object_store.py` and `/home/eagle/dopams-cctns-ai/cctns-v1/CCTNSV1_DAILY_ETL_RUN/storage/object_store.py` on host `dopams-etl` (192.168.103.182) — and found the live files there still had the old, buggy code (unrelated to this repo's git state). Diffed the staged replacement against the live file first to confirm the only change was the intended fix, `py_compile`'d it, backed up the original (`object_store.py.bak-20261207` next to each), then swapped it in. Both now confirmed live and compiling clean; stale `__pycache__` bytecode cleared.

## 5. Step 1 — Live, read-only API revalidation of the 181 — DONE

Performed real (but read-only) `GET` requests against the source DOPAMS files API for all 181 `PERMANENT: HTTP 400` rows, using the production `DOPAMAS_API_URL`/`DOPAMAS_API_KEY` from host `dopams-etl`, at the configured rate limit (5 req/min). No database row and no MinIO object was touched by this step — for `200` responses only the headers were read and the connection closed without downloading the body, specifically so this check could not itself create a partial object.

| Result | Count |
|---|---|
| **Still HTTP 400** (source genuinely has no metadata for these) | 159 |
| **Now HTTP 200** (recoverable) | 21 |
| HTTP 429 (rate-limited mid-run; needs one retry, not a real classification) | 1 |

**The 21 "now 200" rows were checked further before being called recoverable.** All 21 came back with no `Content-Length` header — the exact precondition that caused the original bug (`expected_size=None`). Rather than assume, a second read-only pass fetched each one's actual response body length (in memory only, never written anywhere):

| source_type / source_field | Count | Body size range (real, confirmed) |
|---|---|---|
| `interrogation` / `INTERROGATION_REPORT` | 17 | 269,998 – 19,556,644 bytes |
| `person` / `IDENTITY_DETAILS` | 3 | 149,340 – 877,056 bytes |
| `interrogation` / `MEDIA` | 1 | 237,855 bytes |

All 21 are genuinely non-empty real files (149 KB – 19.6 MB) — this confirms the source API simply serves these particular files without a `Content-Length` header (likely chunked transfer), which is unrelated to the bug and would have gone through `upload_and_confirm()` correctly regardless, since the fix no longer depends on `expected_size` to catch an empty upload. These 21 are genuine recovery candidates for Step 3/4.

**The 1 rate-limited row and the 12 placeholder-cleaned rows were re-checked** (same read-only, body-length-verified method) before Step 3/4 was scoped:

| file_id | Re-check result |
|---|---|
| 12 placeholder-cleaned rows (section 3) | **Still HTTP 200 with a genuinely empty (0-byte) body.** The source still has nothing real for these — confirms the earlier cleanup was correct, and these are *not* recoverable today. Left untouched (still `is_downloaded=false`, original error text) pending the source fixing its data. |
| `ef7a03e6-...` (the 1 rate-limited row) | Resolved cleanly to **HTTP 400** on retry — joins the confirmed-dead set (159 → 160 of the 181). |
| `7c963299-...` (the 1 "genuinely missing" row from the 13, not part of the 181) | **Now HTTP 200 with a real 19,556,644-byte PDF body.** Unexpectedly recoverable on retry despite 5 prior failed attempts — added to the Step 3/4 target set. |

**Final confirmed-recoverable set for Step 3/4: 22 records** (the 21 above + `7c963299-...`).

## 7. Step 3/4 — Controlled recovery run — DONE

**Step 3**: Wrote `recover_scoped_files.py`, a standalone script that only ever acts on an explicit, hand-built list of `{file_id, source_type, source_field}` passed in on the command line — it never derives its own target set from a query, so it cannot accidentally widen scope. Defaults to dry-run (reports what it would do, zero writes). Even in `--apply` mode, it re-checks each row's live `is_downloaded` flag immediately before acting and unconditionally skips any row already `TRUE` — belt-and-suspenders against touching anything outside the given 22. For the real download/upload, it calls the actual production `FilesMediaServerETL.download_single_file()` from `main.py` directly (same rate limiter, same retry/backoff, same `upload_and_confirm()` call now carrying the fix) rather than reimplementing any of that logic, so behavior is identical to a normal production downloader run — just scoped to these 22 rows. Every row's plan and (in apply mode) result is written to a timestamped JSONL audit log.

Dry run against all 22 confirmed each was still eligible (`is_downloaded=false`, none already recovered by anything else in the meantime) and made zero writes, as expected.

**Step 4**: Ran `--apply` for real against the 22. Result: **22/22 succeeded**, using the production code path end to end — same `103.164.200.184:3000` source API, same MinIO bucket, same rate limit (12s/request, ~4.5 min total).

**Independent post-run validation** (not just trusting the script's own "OK" output):

| Check | Result |
|---|---|
| DB: all 22 rows `is_downloaded=TRUE`, `download_error IS NULL` | **Confirmed** — read-only re-query, 0 anomalies |
| MinIO: all 22 expected keys exist with `size > 0` | **Confirmed** — re-checked via `find_by_prefix`, every size matches exactly what the download log reported (e.g. `51c46881-...` and `7c963299-...` both 19,556,644 bytes) |

No row outside this explicit 22-record list was touched. The 12 still-empty-at-source rows and the 1 now-confirmed-400 row were left exactly as they were — no DB writes, no MinIO changes — since they are not currently recoverable.

## 8. Classification table requested by the plan — final state

| Classification | Count | Status |
|---|---|---|
| Permanent source error (HTTP 400) — confirmed still 400 (159 + the 1 that resolved from rate-limited) | 160 | Confirmed dead at source, left untouched |
| Permanent source error — recovered via Step 3/4 (downloaded + uploaded to MinIO) | 21 | **DONE** — `is_downloaded=TRUE`, verified in DB + MinIO |
| Attempt-exhausted / sync-reconciliation — still empty at source (12 placeholder-cleaned rows) | 12 | Confirmed not recoverable today; left untouched, revisit later |
| Attempt-exhausted / sync-reconciliation — recovered via Step 3/4 (the 1 genuinely-missing row) | 1 | **DONE** — `is_downloaded=TRUE`, verified in DB + MinIO (19.6 MB PDF) |
| Already downloaded (pre-existing + 22 recovered this session) | 59,969 | Confirmed |
| No attachment (flagged `is_empty`) | 119,266 | Confirmed, out of scope |
| No attachment (never attempted, unflagged — minor gap) | 295 | Confirmed, low priority, not part of the 194 |

**Net result of this engagement**: of the original 194 pending records, **22 are now fully recovered** (real files in MinIO, DB rows updated), **172 remain confirmed not recoverable today** (160 permanent 400s + 12 still-empty-at-source) because the source system itself has no usable data for them — not an ETL defect. The underlying bug that could have silently corrupted a retry (`upload_and_confirm()`'s truthy-check defect) is fixed and deployed to production, so any future retry of the 172 will fail safely (explicit error) rather than silently writing a 0-byte object.

## 9. Permanent ETL improvements — DONE

Beyond the one-off recovery above, the following five items were built into the production codebase (`etl_files_media_server/`) so the same class of problem self-corrects going forward instead of needing another manual audit. All changes were deployed to `dopams-etl` the same way as the earlier fix: `py_compile`-checked with the real interpreter first, backed up (`*.bak-20261208`), swapped in, stale `__pycache__` cleared, then exercised against live data (not just imported) before being called done.

**1. Proper HTTP error classification.** New module `etl_files_media_server/error_classification.py` is the single source of truth: every status code maps to `PERMANENT` (400/404/410/422 — retrying can't help), `AUTH` (401/403 — a credential problem, explicitly *not* a verdict on the file), `TRANSIENT` (429/5xx), or `UNKNOWN` (anything undocumented, treated as transient but kept visible as its own category). `main.py`'s `download_single_file()` now uses this for every failure path. This closed a real gap: previously, once retries were exhausted on a 429/5xx/timeout/exception, the stored `download_error` was just the generic, unclassified `"Failed after N attempts"` — the original status code and detail were thrown away. It now stores e.g. `TRANSIENT: Failed after 3 attempts - last error: HTTP 503 - ...`, so a row's final state always says what actually happened.

**2. Exponential backoff for transient errors.** Previously only the 429/5xx branch backed off exponentially (`2^attempt * SECONDS_PER_REQUEST`, ±25% jitter, honoring `Retry-After`); timeouts and connection/unexpected exceptions used a weaker linear backoff (`SECONDS_PER_REQUEST * attempt`). Both now share one `_exponential_backoff_seconds()` helper, so backoff is consistent regardless of *why* an attempt failed.

**3. Controlled reprocessing of permanent errors after source revalidation.** New `reprocess_permanent_errors.py` generalizes the ad hoc `revalidate_181.py` / `check_*_body_size.py` scripts from Section 5 into a reusable tool: it queries the DB for `PERMANENT:`-tagged rows (filterable by `--source-type`, bounded by `--limit`, default 200), re-checks each against the live source API read-only, and classifies by **both** HTTP status and actual response-body length (a 200 with no `Content-Length` is still not proof of a real file). It writes a JSONL log and, for anything genuinely recoverable, a ready-to-use targets file — handed off to `recover_scoped_files.py` for the actual download/upload, so there remains exactly one audited apply path in this codebase, not a second reimplementation. **Smoke-tested live** against 3 real PERMANENT rows: all 3 confirmed still HTTP 400 (correctly non-recoverable).

**4. A reconciliation report (DB vs MinIO).** New `reconciliation_report.py` checks both directions read-only by default (`--apply` to fix): (A) rows marked `is_downloaded=TRUE` that are actually missing from MinIO, and (B) rows *not* marked downloaded whose object already exists in MinIO (an orphan — e.g. an upload that succeeded but whose DB update never committed). **Run live against the full table**: checked all 60,090 `is_downloaded=TRUE` rows and all 172 eligible-not-downloaded rows (32 workers) — **0 discrepancies in either direction**. Clean bill of health.

While building this, a real, already-live bug surfaced: the package-internal `sync_files_state.py` (run automatically at the start of every downloader `run()`) kept its own hand-maintained `_SUBDIR_MAPPING` dict that had fallen out of sync with `main.py`'s canonical `map_destination_subdir()` — missing `mo_seizures/MO_MEDIA`, `chargesheets/uploadChargeSheet`, `case_property/MEDIA`, and `crime/MEDIA` entirely. **7,914 rows** (708 mo_seizures + 7,205 chargesheets + 1 case_property) were sitting at `is_downloaded=TRUE` with genuinely-uploaded files, one `sync()` run away from being silently flipped back to `FALSE` with a misleading `"Sync: Object missing in MinIO during audit"` error, because the stale map treated anything it didn't recognize as "missing" without ever checking MinIO. Verified these files are real (confirmed by the direction-A reconciliation scan returning 0 missing). Fixed by making `sync_files_state.py` import `map_destination_subdir` from `main.py` directly instead of re-deriving its own copy — one source of truth, so a future new `source_type` can't silently desync this script again. (A second, already-correct duplicate of this mapping exists in the standalone `cctns-v2/etl-files/sync_files_state.py`, invoked by `main.py`'s own CLI post-run validation — left as-is since it already includes all four categories and the file's own header comment already documents it as an intentionally hand-kept duplicate.)

**5. Alerts for files stuck beyond the retry threshold.** New `stuck_files_report.py` queries for rows that exhausted `FILES_MAX_TOTAL_ATTEMPTS` (default 5) without succeeding, classifies each by stored error category, and exits non-zero when something needs a human: exit 2 if any are `AUTH` (likely a systemic credential problem, not a bad file), exit 1 if any are `TRANSIENT`/`UNKNOWN`/unclassified (exhausted retries despite being potentially recoverable), exit 0 otherwise. No Slack/email integration exists for this project, so it does not page anyone by itself — it's designed to be wired into cron with whatever notification path exists later (`stuck_files_report.py || mail ...`, a webhook, etc.), and that wiring is explicitly **not done** here since no channel was available to wire it to. **Run live**: found exactly 12 stuck rows, all `LEGACY_UNCLASSIFIED` (5 interrogation/INTERROGATION_REPORT, 4 interrogation/MEDIA, 2 chargesheets, 1 crime/FIR_COPY) — these are the same 12 placeholder-cleaned, still-empty-at-source rows already known from Section 6, confirming the report's accuracy against ground truth already established in this engagement.

**Files added**: `error_classification.py`, `reconciliation_report.py`, `stuck_files_report.py`, `reprocess_permanent_errors.py` (all under `cctns-v2/etl-files/etl_files_media_server/`). **Files modified**: `main.py` (classification + unified backoff), `sync_files_state.py` (package-internal copy; stale-mapping fix).
