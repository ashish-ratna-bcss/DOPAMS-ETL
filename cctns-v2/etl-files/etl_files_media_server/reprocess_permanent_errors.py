"""Controlled reprocessing of PERMANENT-error rows after source revalidation.

Generalizes the ad hoc revalidate_181.py / check_*_body_size.py scripts used
during the 2026-12 V2 recovery into one reusable, repo-resident tool:
read-only re-check of the live source API for rows the DB currently has
marked PERMANENT, classifying each by BOTH HTTP status AND actual
response-body length in one pass -- a 200 with no Content-Length header is
not, by itself, proof of a real file (see upload_and_confirm()'s history).

This script never writes to the DB or to MinIO. Its only output is a
revalidation log plus a ready-to-use targets file for recover_scoped_files.py,
which remains the single audited, scope-limited path that actually
downloads and uploads anything -- so there is exactly one apply
implementation in this codebase, not a second one duplicated here.

Usage:
    python3 reprocess_permanent_errors.py                      # revalidate up to 200 PERMANENT rows
    python3 reprocess_permanent_errors.py --limit all           # revalidate every PERMANENT row
    python3 reprocess_permanent_errors.py --source-type interrogation
    # then, if anything came back recoverable:
    python3 recover_scoped_files.py reprocess_recoverable_<ts>.json          # dry run
    python3 recover_scoped_files.py reprocess_recoverable_<ts>.json --apply  # real run
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

CURRENT_DIR = Path(__file__).resolve().parent
_REPO_ROOT = CURRENT_DIR.parents[1]
sys.path.insert(0, str(CURRENT_DIR))
sys.path.insert(0, str(_REPO_ROOT))

import psycopg2  # noqa: E402

from env_utils import first_env, get_int_env  # noqa: E402
from config import DB_CONFIG, API_CONFIG  # noqa: E402
from etl_files_media_server.error_classification import classify_status_code  # noqa: E402

FILES_TABLE = first_env("FILES_TABLE", default="files")
FILES_API_MAX_RPM = get_int_env("FILES_API_MAX_RPM", 5)
SECONDS_PER_REQUEST = 60.0 / max(1, FILES_API_MAX_RPM)
FILES_BASE_URL = (API_CONFIG.get("files_url") or f"{API_CONFIG['base_url'].rstrip('/')}/files").rstrip("/")


def fetch_permanent_rows(source_type, limit):
    conn = psycopg2.connect(**DB_CONFIG)
    conn.set_session(readonly=True, autocommit=False)
    try:
        with conn.cursor() as cur:
            sql = f"""
                SELECT file_id, source_type, source_field
                FROM {FILES_TABLE}
                WHERE download_error LIKE 'PERMANENT:%%'
                  AND file_id IS NOT NULL
                  AND (is_downloaded IS FALSE OR is_downloaded IS NULL)
            """
            params = []
            if source_type:
                sql += " AND source_type = %s"
                params.append(source_type)
            sql += " ORDER BY file_id"
            if limit is not None:
                sql += " LIMIT %s"
                params.append(limit)
            cur.execute(sql, tuple(params))
            return cur.fetchall()
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only revalidation of PERMANENT-error rows")
    parser.add_argument("--source-type", default=None)
    parser.add_argument("--limit", default="200", help="Max rows to revalidate, or 'all' (default 200)")
    args = parser.parse_args()
    limit = None if args.limit.lower() == "all" else int(args.limit)

    rows = fetch_permanent_rows(args.source_type, limit)
    print(f"Revalidating {len(rows)} PERMANENT-error row(s) against the live source API "
          f"({FILES_API_MAX_RPM} req/min, read-only -- no DB or MinIO writes)...")
    if not rows:
        print("Nothing to revalidate.")
        return 0

    headers = {"x-api-key": API_CONFIG["api_key"]}
    timeout = API_CONFIG.get("timeout", 180)

    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    results_path = CURRENT_DIR / f"reprocess_revalidate_{ts}.jsonl"
    recoverable = []

    with results_path.open("w", encoding="utf-8") as out:
        for idx, (file_id, source_type, source_field) in enumerate(rows, start=1):
            url = f"{FILES_BASE_URL}/{file_id}"
            start = time.time()
            status_code = None
            actual_bytes = None
            category = None
            exc_repr = None
            try:
                resp = requests.get(url, headers=headers, timeout=timeout, stream=True)
                status_code = resp.status_code
                if status_code == 200:
                    actual_bytes = 0
                    for chunk in resp.iter_content(chunk_size=65536):
                        actual_bytes += len(chunk)
                    category = "RECOVERABLE" if actual_bytes > 0 else "STILL_EMPTY"
                else:
                    category = classify_status_code(status_code)
                resp.close()
            except Exception as exc:  # noqa: BLE001
                exc_repr = repr(exc)
                category = "TRANSIENT"

            record = {
                "file_id": str(file_id), "source_type": source_type, "source_field": source_field,
                "status_code": status_code, "actual_bytes": actual_bytes,
                "category": category, "exception": exc_repr,
            }
            out.write(json.dumps(record) + "\n")
            out.flush()
            print(f"[{idx}/{len(rows)}] {file_id} ({source_type}/{source_field}) -> "
                  f"status={status_code} bytes={actual_bytes} category={category}")

            if category == "RECOVERABLE":
                recoverable.append({"file_id": str(file_id), "source_type": source_type, "source_field": source_field})

            elapsed = time.time() - start
            if idx < len(rows):
                time.sleep(max(0.0, SECONDS_PER_REQUEST - elapsed))

    print(f"\nRevalidation done. Full results: {results_path}")
    print(f"Recoverable: {len(recoverable)} / {len(rows)}")

    if recoverable:
        targets_path = CURRENT_DIR / f"reprocess_recoverable_{ts}.json"
        targets_path.write_text(json.dumps(recoverable, indent=2), encoding="utf-8")
        print(f"\n{len(recoverable)} row(s) are now genuinely recoverable (real, non-empty body).")
        print(f"Target list written to: {targets_path}")
        print("Next step (dry-run first, as always):")
        print(f"  python3 recover_scoped_files.py {targets_path}")
        print(f"  python3 recover_scoped_files.py {targets_path} --apply")
    else:
        print("\nNone of the revalidated rows are currently recoverable; the source still has no usable data for them.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
