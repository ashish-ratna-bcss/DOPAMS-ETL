"""Reconciliation report: database status vs actual MinIO availability.

Read-only by default. Checks both directions:
  A) is_downloaded = TRUE in the DB, but the object is actually missing from
     MinIO. This is the same check sync_files_state.py performs
     automatically at the start of every downloader run; this script only
     *reports* it (no DB write) unless --apply is given.
  B) is_downloaded is NOT TRUE (FALSE or NULL), but the object already
     exists in MinIO with real bytes -- an orphan, e.g. from a run that
     uploaded successfully but crashed before the DB update committed, or
     from a retry whose earlier attempt actually succeeded. --apply marks
     these is_downloaded = TRUE; the file is genuinely already there.

Eligibility for direction B mirrors fetch_files_rows()'s WHERE clause in
main.py (file_id IS NOT NULL, has_field IS TRUE, is_empty IS FALSE) so it
only considers rows the downloader would ever actually attempt.

Usage:
    python3 reconciliation_report.py                 # read-only report
    python3 reconciliation_report.py --apply          # also fixes both directions
    python3 reconciliation_report.py --out report.md  # also write the report to a file
"""
from __future__ import annotations

import argparse
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

CURRENT_DIR = Path(__file__).resolve().parent  # outer etl_files_media_server dir (has config.py)
_REPO_ROOT = CURRENT_DIR.parents[1]  # cctns-v2/, where env_utils.py lives
sys.path.insert(0, str(CURRENT_DIR))
sys.path.insert(0, str(_REPO_ROOT))

import psycopg2  # noqa: E402

from env_utils import first_env  # noqa: E402
from config import DB_CONFIG  # noqa: E402
from etl_files_media_server.main import map_destination_subdir  # noqa: E402
from etl_files_media_server.object_store import get_object_store  # noqa: E402

FILES_TABLE = first_env("FILES_TABLE", default="files")
WORKER_COUNT = int(first_env("RECONCILE_WORKER_COUNT", default="32"))


def _check_rows(rows, want_present: bool):
    """rows: [(file_id, source_type, source_field), ...].
    want_present=False -> return file_ids that are MISSING from MinIO (direction A).
    want_present=True  -> return file_ids that ARE PRESENT in MinIO (direction B).
    """
    store = get_object_store()
    hits = []

    def _check(row):
        file_id, source_type, source_field = row
        subdir = map_destination_subdir(source_type, source_field)
        if subdir is None:
            # Unmapped combination: direction A treats "can't verify" as
            # missing (conservative -- flags it for a human look); direction
            # B can never find an orphan for a combination with no key shape.
            return file_id, (not want_present)
        prefix = f"{subdir}/{file_id}."
        found = store.find_by_prefix(prefix) is not None
        return file_id, (found == want_present)

    with ThreadPoolExecutor(max_workers=WORKER_COUNT) as ex:
        futures = [ex.submit(_check, row) for row in rows]
        for fut in as_completed(futures):
            file_id, matched = fut.result()
            if matched:
                hits.append(file_id)
    return hits


def main() -> int:
    parser = argparse.ArgumentParser(description="DB vs MinIO reconciliation report")
    parser.add_argument("--apply", action="store_true", help="Also fix discrepancies found (default: read-only report)")
    parser.add_argument("--out", help="Also write the report to this path")
    args = parser.parse_args()

    conn = psycopg2.connect(**DB_CONFIG)
    conn.set_session(readonly=not args.apply, autocommit=False)
    cur = conn.cursor()

    print("Connected. Fetching rows for direction A (DB says downloaded)...")
    cur.execute(f"""
        SELECT file_id, source_type, source_field
        FROM {FILES_TABLE}
        WHERE is_downloaded IS TRUE AND file_id IS NOT NULL
    """)
    downloaded_rows = cur.fetchall()
    print(f"  {len(downloaded_rows)} rows marked is_downloaded = TRUE")

    print("Fetching rows for direction B (DB says not downloaded, eligible)...")
    cur.execute(f"""
        SELECT file_id, source_type, source_field
        FROM {FILES_TABLE}
        WHERE (is_downloaded IS FALSE OR is_downloaded IS NULL)
          AND file_id IS NOT NULL
          AND has_field IS TRUE
          AND is_empty IS FALSE
    """)
    not_downloaded_rows = cur.fetchall()
    print(f"  {len(not_downloaded_rows)} rows eligible but not marked downloaded")

    print(f"\nChecking direction A against MinIO ({WORKER_COUNT} workers)...")
    missing_ids = set(_check_rows(downloaded_rows, want_present=False))
    print(f"  {len(missing_ids)} of {len(downloaded_rows)} marked-downloaded rows are actually missing from MinIO")

    print(f"\nChecking direction B against MinIO ({WORKER_COUNT} workers)...")
    orphan_ids = set(_check_rows(not_downloaded_rows, want_present=True))
    print(f"  {len(orphan_ids)} of {len(not_downloaded_rows)} not-downloaded rows already exist in MinIO (orphans)")

    rows_by_id = {r[0]: r for r in downloaded_rows + not_downloaded_rows}
    by_source = Counter()
    for fid in missing_ids:
        row = rows_by_id.get(fid)
        if row:
            by_source[("DB=TRUE but missing in MinIO", row[1], row[2])] += 1
    for fid in orphan_ids:
        row = rows_by_id.get(fid)
        if row:
            by_source[("orphan: in MinIO but DB != TRUE", row[1], row[2])] += 1

    lines = [
        f"# Reconciliation report ({datetime.now(timezone.utc).isoformat()})",
        "",
        f"- Rows checked (DB=TRUE): {len(downloaded_rows)}",
        f"- Rows checked (DB!=TRUE, eligible): {len(not_downloaded_rows)}",
        f"- **Direction A** -- DB says downloaded, MinIO disagrees: **{len(missing_ids)}**",
        f"- **Direction B** -- DB says not downloaded, MinIO already has it (orphan): **{len(orphan_ids)}**",
        "",
        "| Discrepancy | source_type | source_field | count |",
        "|---|---|---|---|",
    ]
    for (kind, st, sf), count in sorted(by_source.items(), key=lambda kv: -kv[1]):
        lines.append(f"| {kind} | {st} | {sf} | {count} |")
    report_text = "\n".join(lines)
    print("\n" + report_text)

    if args.out:
        Path(args.out).write_text(report_text, encoding="utf-8")
        print(f"\nReport written to {args.out}")

    if not args.apply:
        print("\nRead-only run (pass --apply to fix). No DB writes made.")
        conn.close()
        return 0

    print(f"\n--apply: fixing {len(missing_ids)} direction-A row(s) (flip to is_downloaded=FALSE)...")
    if missing_ids:
        cur.execute(
            f"""
            UPDATE {FILES_TABLE}
            SET is_downloaded = FALSE,
                download_error = 'Reconciliation: object missing in MinIO at expected prefix'
            WHERE file_id = ANY(%s::uuid[])
            """,
            (list(missing_ids),),
        )
    print(f"--apply: fixing {len(orphan_ids)} direction-B row(s) (flip to is_downloaded=TRUE)...")
    if orphan_ids:
        cur.execute(
            f"""
            UPDATE {FILES_TABLE}
            SET is_downloaded = TRUE,
                downloaded_at = CURRENT_TIMESTAMP,
                download_error = NULL
            WHERE file_id = ANY(%s::uuid[])
            """,
            (list(orphan_ids),),
        )
    conn.commit()
    print("Done.")
    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
