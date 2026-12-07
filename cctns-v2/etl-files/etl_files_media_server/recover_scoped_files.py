"""Controlled, scoped recovery for a known, explicit list of file_ids.

Safety properties:
  - The target set is an explicit JSON list given on the command line. This
    script never derives its own target set from a broad query (e.g. "all
    PERMANENT errors") -- it can only ever touch exactly the file_ids it is
    given.
  - Default mode is dry-run: no DB writes, no API calls, no MinIO writes.
    It only re-checks the current DB state of each target row (read-only)
    and reports what WOULD happen.
  - Before any real action (even in --apply mode), each row's current
    is_downloaded flag is re-checked. Any row that is already
    is_downloaded = TRUE is skipped and logged -- this script never
    touches an already-downloaded row, even if it appears in the input
    list (e.g. because it was recovered by something else in the meantime).
  - --apply reuses the production FilesMediaServerETL.download_single_file()
    code path from main.py verbatim (same rate limiting, same retries, same
    upload_and_confirm() call, same DB update semantics) rather than
    reimplementing any of it, so behavior is identical to a normal
    downloader run, just scoped to this explicit list.
  - Every attempt (dry-run or real) is written to a timestamped JSONL audit
    log in the current directory.

Usage:
    python3 recover_scoped_files.py targets.json            # dry run (default)
    python3 recover_scoped_files.py targets.json --apply     # real run

targets.json: [{"file_id": "...", "source_type": "...", "source_field": "..."}, ...]
"""
from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

CURRENT_DIR = Path(__file__).resolve().parent  # outer etl_files_media_server dir (has config.py)
_REPO_ROOT = CURRENT_DIR.parents[1]  # cctns-v2/, where env_utils.py lives
sys.path.insert(0, str(CURRENT_DIR))
sys.path.insert(0, str(_REPO_ROOT))

import psycopg2  # noqa: E402

from env_utils import first_env  # noqa: E402
from config import DB_CONFIG  # noqa: E402

FILES_TABLE = first_env("FILES_TABLE", default="files")


def load_targets(path: str) -> list[dict]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    for row in data:
        if not {"file_id", "source_type", "source_field"} <= row.keys():
            raise ValueError(f"target row missing required keys: {row}")
    return data


def current_state(file_ids: list[str]) -> dict[str, dict]:
    """Read-only lookup of current is_downloaded/download_error/attempts."""
    conn = psycopg2.connect(**DB_CONFIG)
    conn.set_session(readonly=True, autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT file_id, is_downloaded, download_error, download_attempts
                FROM {FILES_TABLE}
                WHERE file_id = ANY(%s::uuid[])
                """,
                (file_ids,),
            )
            return {
                str(row[0]): {"is_downloaded": row[1], "download_error": row[2], "download_attempts": row[3]}
                for row in cur.fetchall()
            }
    finally:
        conn.close()


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: recover_scoped_files.py targets.json [--apply]")
        return 2
    targets_path = sys.argv[1]
    apply_mode = "--apply" in sys.argv[2:]

    targets = load_targets(targets_path)
    file_ids = [str(t["file_id"]) for t in targets]
    state_before = current_state(file_ids)

    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    audit_path = CURRENT_DIR / f"recovery_audit_{'apply' if apply_mode else 'dryrun'}_{ts}.jsonl"

    print(f"Mode: {'APPLY (real downloads + DB writes)' if apply_mode else 'DRY-RUN (no writes)'}")
    print(f"Targets: {len(targets)}; audit log: {audit_path}")

    scoped: list[dict] = []
    with audit_path.open("w", encoding="utf-8") as audit:
        for t in targets:
            fid = str(t["file_id"])
            before = state_before.get(fid)
            record = {
                "ts": datetime.now(timezone.utc).isoformat(),
                "file_id": fid,
                "source_type": t["source_type"],
                "source_field": t["source_field"],
                "state_before": before,
            }
            if before is None:
                record["action"] = "SKIP_NOT_FOUND_IN_DB"
                audit.write(json.dumps(record) + "\n")
                print(f"SKIP (not found in DB): {fid}")
                continue
            if before["is_downloaded"]:
                record["action"] = "SKIP_ALREADY_DOWNLOADED"
                audit.write(json.dumps(record) + "\n")
                print(f"SKIP (already is_downloaded=TRUE, never touched): {fid}")
                continue
            record["action"] = "WOULD_DOWNLOAD" if not apply_mode else "DOWNLOAD"
            audit.write(json.dumps(record) + "\n")
            scoped.append(t)

        audit.flush()

        if not apply_mode:
            print(f"\nDRY RUN: {len(scoped)}/{len(targets)} rows would be attempted "
                  f"(see {audit_path} for the full per-row plan). No API calls, no writes made. "
                  f"Re-run with --apply to execute.")
            return 0

        if not scoped:
            print("\nNothing eligible to download after safety filtering. Exiting.")
            return 0

        # --apply: reuse the real production downloader code path verbatim.
        from etl_files_media_server.main import FilesMediaServerETL  # noqa: E402

        etl = FilesMediaServerETL()
        if not etl.connect_db():
            print("ERROR: could not connect to DB for apply run.")
            return 1

        results = []
        try:
            for idx, t in enumerate(scoped, start=1):
                fid = str(t["file_id"])
                print(f"[{idx}/{len(scoped)}] downloading file_id={fid} "
                      f"(source_type={t['source_type']}, source_field={t['source_field']}) ...")
                start = time.time()
                success = etl.download_single_file(fid, t["source_type"], t["source_field"])
                elapsed = time.time() - start
                results.append({"file_id": fid, "success": success, "elapsed_s": round(elapsed, 1)})
                print(f"    -> {'OK' if success else 'FAILED'} ({elapsed:.1f}s)")
        finally:
            etl._flush_pending_db_updates()
            etl.close_db()

        with audit_path.open("a", encoding="utf-8") as audit:
            for r in results:
                audit.write(json.dumps({"ts": datetime.now(timezone.utc).isoformat(), "result": r}) + "\n")

        ok = sum(1 for r in results if r["success"])
        print(f"\nAPPLY RUN DONE: {ok}/{len(results)} succeeded. Full audit log: {audit_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
