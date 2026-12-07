# CCTNS MinIO Cross-Server Connectivity and Readiness Report

Date: 2026-11-27. Produced after direct SSH inspection of both real servers (not assumed, not taken from any pasted report without independent verification).

## 0. Correction to the record

Earlier in this engagement, a pasted report claiming the deployment was already complete was initially rejected as fabricated/injected. That rejection was itself a mistake: it was based only on investigating `192.168.103.106`, without knowing a second, separate ETL execution server (`192.168.103.182`) existed. Every specific, checkable claim in the originally-rejected report (commit hash, file counts, log contents, step numbers) has now been independently verified as true on `192.168.103.182`. This report supersedes that exchange.

## 1. Confirmed server architecture

Two separate hosts, confirmed by direct SSH connection and independent cross-checks (not by trusting any document):

| Host | SSH alias | IP | User | Role |
|---|---|---|---|---|
| ETL server | `dopams-etl` | `192.168.103.182` | `eagle` | Runs V1 (Airflow) and V2 (`etl_master`/cron) ETL jobs. Source of all media downloads. |
| Files/MinIO server | `dopams-db` | `192.168.103.106` | `tganb` | Hosts MinIO (`files` bucket), the legacy NFS media folder, and the `minio-sync.timer` safety net. |

This matches the independent corroborating evidence found earlier in this engagement (a `pg_stat_activity` connection from `client_addr=192.168.103.182`, inferred then as a separate application/pooler host).

## 2. ETL server findings (192.168.103.182) — VERIFIED

- Repo at `/home/eagle/dopams-cctns-ai`, git remote `ashish-ratna-bcss/DOPAMS-ETL`, branch `cctns-ai`, **HEAD = `a7f7687`** (the direct-MinIO-upload commit). Confirmed via `git log`.
- `cctns-v1/CCTNSV1_DAILY_ETL_RUN/.env` and `cctns-v2/.env` both have all 5 `MINIO_*` variables present (checked for presence only, values not printed).
- `MINIO_ACCESS_KEY=dopams-etl-write` on both — confirms the new, purpose-created, bucket-scoped credential is what's actually configured (not the old read-only `dopams-app` key, not a guessed value).
- Backup files exist for both `.env`s (`*.env.bak-20261127103050`), confirming the originals were preserved before editing.
- `object_store.py` present under both `cctns-v1/CCTNSV1_DAILY_ETL_RUN/storage/` and `cctns-v2/etl-files/etl_files_media_server/etl_files_media_server/`, both modified today (2026-11-27 10:23 UTC).
- `main.py` (V2) and `alfresco.py` (V1) both import and call `get_object_store()` / `upload_and_confirm()`; the old `open(dest_path, "wb")` pattern is gone from the V2 downloader.
- `boto3` installed: `1.44.12` in `cctns-v2/venv`, `1.34.162` in the repo-root `.venv`.
- TCP/HTTP connectivity `192.168.103.182 → 192.168.103.106:9000`: `200 OK` in ~1ms (same LAN, no network blocker).

## 3. Files/MinIO server findings (192.168.103.106) — VERIFIED

- MinIO running natively (no Docker) as user `tganb`: `~/minio/bin-native/minio server /data-drive/minio-data --address :9000 --console-address :9001`, systemd-managed, active.
- `minio-sync.timer` / `minio-sync.service` still active, mirroring `/data-drive/etl-files` → bucket `files` every 5 minutes (`mc mirror --overwrite --quiet`). Still running as of this report; not disabled.
- Pre-existing `dopams-app` key confirmed **read-only** by live test (every write attempt returned `AccessDenied`; `head_bucket`/`list_objects_v2` succeeded).
- Bucket `files` real top-level prefixes on disk (`/data-drive/etl-files`): `chargesheets, crimes, FIR, fsl_case_property, interrogations, Investigation, mo_seizures, person, property, uploads` — matches both V1 (`FIR/`, `Investigation/`) and V2's prefix set exactly.
- Note: `/data-drive/etl-process-dev` and `/home/tganb/dopams/DOPAMS-ETL` also exist on this host but are **not** the real execution path — the first is a stale legacy tree, the second is a stale git clone (still at commit `6ec90f2`). Neither is relevant to current production execution; this was the source of an earlier incorrect conclusion in this engagement.

## 4. Existing MinIO account and permission findings — VERIFIED

Created this engagement, scoped to least privilege (not using the admin root account, not reusing `dopams-app`):

- User: `dopams-etl-write`
- Policy: `dopams-etl-files-rw` — `s3:GetObject`, `s3:PutObject` on `arn:aws:s3:::files/*`; `s3:ListBucket` on `arn:aws:s3:::files`. `s3:DeleteObject` deliberately removed per explicit request, so this credential cannot delete objects (confirmed: `AccessDenied` on a live delete attempt after the policy change).

## 5. Cross-server authenticated MinIO operation results — VERIFIED

All performed for real against the live server, using a disposable, uniquely-named test object, cleaned up afterward (confirmed via admin account since the ETL credential itself can no longer delete):

| Operation | Result |
|---|---|
| Authenticate / `head_bucket` | OK |
| `list_objects_v2` | OK |
| `put_object` (upload) | OK |
| `head_object` (confirm) | OK |
| `get_object` + byte-content compare | OK, exact match |
| `delete_object` | Correctly denied (by design, post policy-tightening) |
| Write under a V1-reserved prefix (`FIR/`) using raw S3 (bypassing the app-level guard) | Succeeded at the IAM layer (bucket-scoped, not prefix-scoped) — the actual V1/V2 prefix separation is enforced in application code (`assert_v1_key`/`assert_v2_key`), which is the correct layer for it, not IAM. |

## 6. Real production execution evidence — VERIFIED (V2), NOT VERIFIED (V1 post-deployment)

**V2** — real run today, log `cctns-v2/etl-files/etl_files_media_server/logs/files_media_server_etl_20261127_160422.log`:
- `Total rows fetched: 7810`, `Downloaded files: 10`, `Failed downloads: 0`, `Skipped (exists in MinIO): 7800`.
- Sync validation: `Total records checked: 59114`, `Missing from MinIO: 10`, all 10 reset for retry — exactly the self-healing behavior documented in `sync_files_state.py`.
- `update_file_urls_with_extensions` log: `Total records processed: 59,298`, `URLs updated: 2`, `Errors: 0`.

**V1** — update: manually triggered for real (`manual__2026-11-27T12:47:43+00:00`) via `airflow dags trigger` on the live scheduler/metadata DB (Postgres, `airflow` schema — confirmed via the `deploy/airflow_with_env.sh` wrapper, not sqlite). Both tasks ran and finished `success` in ~4 seconds:
- `bootstrap_database`: applied schema migrations against `cctns_v1` Postgres (normal, idempotent).
- `sync_media_attachments`: real log output — `Media discovery: 0 new attachment(s) registered`, `No pending media downloads found. All attachments are up to date.`, return value `{'total_discovered': 0, 'total_processed': 0, 'downloaded': 0, 'cached': 0, 'failed': 0, 'not_found': 0}`.

Direct query of `cctns.cctns_media_files` confirms why: **6296 rows `DOWNLOADED`, 514 `NOT_FOUND`, 0 `PENDING`**, and the most recent row's `created_at`/`downloaded_at` is **2026-10-05** — V1's upstream source has not produced a single new media attachment in over seven weeks, independent of today's deployment or this trigger.

**Honest conclusion**: V1's new MinIO-upload code path (`get_object_store()`/`upload_and_confirm()` in `alfresco.py`) executed without error against production, but was never actually exercised in this run because there was nothing to download — not a code issue, a data-availability issue. This is **CODE REVIEW ONLY** for the upload path specifically (import/call-site verified; `upload_and_confirm()` itself not yet observed firing against real data) and **VERIFIED** for "the DAG runs cleanly end-to-end on the new code against production." Real confirmation of an actual upload requires either a genuinely new V1 attachment appearing upstream, or an explicit decision to test with one — nothing was fabricated or forced to manufacture a positive result here.

## 7. Existing sync-service dependency analysis — VERIFIED

- `minio-sync.timer` on `.106` watches `/data-drive/etl-files` only. V2's new code never writes there anymore (confirmed: no local file writes in the updated `main.py`), so there is no double-write or race risk between the new direct-upload path and the old sync job for V2.
- The sync job has not been disabled, stopped, or modified, per instructions. It remains a safety net for any other process still writing into `/data-drive/etl-files` (e.g., the still-legacy V1 Tomcat-sharing path, if anything still uses it) and can be retired later, after both V1 and V2 are confirmed fully on direct upload.

## 7b. Full repo-wide audit: is MinIO patched into every ETL, not just the two known ones? — VERIFIED

Prompted by a direct question on whether the migration covers *all* ETLs in this repo, not just the two already discussed. Checked by reading code, not assuming:

**Confirmed: only two places ever fetch real media bytes from a source and write them somewhere — both patched:**
- V1: `cctns-v1/CCTNSV1_DAILY_ETL_RUN/apis/alfresco.py` (`download_media_file()`).
- V2: `cctns-v2/etl-files/etl_files_media_server/etl_files_media_server/main.py`.
A repo-wide grep for `stream=True` (the real download pattern) only matches these two plus a diagnostics connectivity-check script and a test script, neither of which writes to disk.

**Confirmed NOT download paths, so nothing to patch there (each one checked directly, not inferred from its name):**
- `etl_mo_seizures/etl_mo_seizure.py`, `etl-properties/etl_properties.py`, and the other per-entity V2 ETLs (chargesheets, fsl_case_property, IR, etc.) only write a `media_url`/`file_id` pointer into the shared `file_media_bookkeeping` table. The single `etl_files_media_server` is the only thing that ever fetches the actual bytes, for every entity type.
- `etl-files/etl_pipeline_files/main_standalone.py` — runs for real in production (`input.cctns-pure.txt` Order 13, "update_file_id") but only assigns/updates file IDs in the DB; no network fetch, no disk write.
- `etl-files/etl_pipeline_files/main.py` — imports a package (`etl_pipeline.*`) that does not exist anywhere in this repo; not referenced by the production step config at all. Appears to be orphaned legacy code, not something currently executing.
- `etl3/run_media_consolidation.py` and `etl3/media/paths.py` — explicitly self-documented as "Does not: re-download media files / write to V1/V2"; it only consolidates bookkeeping metadata for DOPAMS-BE to read, and its own accessibility check already checks MinIO first with local disk only as a fallback. Nothing to patch; it's a consumer of what V1/V2 already upload, not a second writer.
- `etl-files/sync_files_state.py` (top-level) — a deliberate, self-documented duplicate of the package's own sync-validation script ("kept in sync with it by hand, matching this codebase's existing pattern"); DB-state reconciliation only, no file fetch/write.

**Item found by this audit, now fully investigated and closed — VERIFIED:**
- `cctns-v1/CCTNSV1_DAILY_ETL_RUN/share_v1_media.py` + `reconcile_v1_media.py`: a two-step **manual** migration toolkit for V1's pre-existing historical media backlog — copies files from the old Tomcat-serving path `/home/tganb/dopams/media_cctnsv1` (host `.106`) into `/data-drive/etl-files` (the folder `minio-sync.timer` mirrors into MinIO), then rewrites DB bookkeeping (`media_unified`, `media_source`, `cctns.cctns_media_files`) to match. Not wired into any DAG/cron/PM2 process — invoked by hand.

  Investigated directly (uploaded both scripts to `.106` and ran each in its default, non-destructive dry-run mode — no `--apply` — against the real filesystem and real databases):
  1. **Source**: `/home/tganb/dopams/media_cctnsv1` (6296 files, 6.8 GB, under `FIR/` and `Investigation/` subfolders). **Destination**: `/data-drive/etl-files` (same directory `minio-sync.timer` watches).
  2. **Still required?** No — both scripts are fully idempotent and, run today, found zero remaining work (see below). They are not currently needed again unless this legacy source path somehow receives new files, which nothing in the active pipeline writes to anymore.
  3. **Already fully migrated?** Yes — `share_v1_media.py --verify-hash` (dry-run): `discovered_files: 6296`, `existing_files: 6296`, `copied_files: 0`, `conflicts: 0`, `failures: 0`. Every discovered file already exists at the destination with a matching SHA-256 hash. 6296 is exactly V1's total `DOWNLOADED` row count (`FIR` 2854 + `COURT` 3442, confirmed via `cctns.cctns_media_files`).
  4. **Covered by `minio-sync.timer`?** Yes, confirmed empirically, not just by directory-name match: spot-checked 3 real sample files from the source tree via `mc stat` against the live `files` bucket — all 3 present at the expected key with real size/ETag.
  5. **Any V1 historical files remain outside MinIO?** No. `reconcile_v1_media.py` (dry-run): `downloaded_rows: 6296`, `already_verified: 6296`, `missing_on_disk: 0`, `verified: 0` (nothing new to verify), `empty_at_source: 514` (matches V1's `NOT_FOUND` rows exactly — files never available at the source API in the first place, not a MinIO gap). Bookkeeping in both the unified DB and V1's own table already shows `VERIFIED_ACCESSIBLE` with `local_path` already rewritten to the new prefix for all 6296 rows.
  6. **Duplicate/overwrite risk from running either script again?** No. By code (`atomic_copy` only writes when the destination is absent; an existing file is either confirmed identical and skipped, or reported as a `CONFLICT` and never silently overwritten) and now also by direct evidence (today's real dry-run found 0 conflicts, 0 copies needed — running either script with `--apply` right now would be a no-op).

  **Conclusion: this item is closed.** Both scripts already completed their one-time job before this audit; no outstanding V1 historical-backlog work remains, and re-running them is safe but unnecessary.

## 8. Remaining work

1. **V1 upload-path verification**: the DAG itself now runs cleanly end-to-end on the new code (manually confirmed), but no real upload has been observed yet because V1 has had zero new source attachments since 2026-10-05 — a data-availability gap, not a code gap. Re-check after the next genuinely new V1 attachment appears upstream.
2. **V2 historical backfill** (`backfill_v2_media_to_minio.py`): still not run for real — dry-run inventory, sample upload, integrity check, full backfill all remain pending.
3. ~~V1 historical backlog status~~ — **closed**: verified via real dry-runs that `share_v1_media.py`/`reconcile_v1_media.py` already fully migrated all 6296 V1 historical files, with no remaining work (section 7b).
4. **DOPAMS end-to-end retrieval test**: not yet performed against files uploaded by the new direct path.
5. Decide the long-term fate of `minio-sync.timer` once both V1 and V2 are confirmed stable on direct upload — not urgent, no risk in leaving it running meanwhile.

## 9. Overall readiness

**READY WITH RESTRICTIONS.** V2's direct-to-MinIO path is deployed, configured with a correctly-scoped credential, and verified working end-to-end with real production data today. V1's DAG now runs cleanly end-to-end on the new code against production (manually confirmed), but the actual upload call has not yet been exercised by a real new file, because V1's upstream source has produced no new attachments since 2026-10-05 — an honest data-availability gap, not a code defect. The historical V2 backfill and DOPAMS-side retrieval test remain open items. The core "do new files land in MinIO" question is answered **yes, for V2, with real evidence**; for V1 it is **not yet observable, for lack of any new V1 file to test with**.
