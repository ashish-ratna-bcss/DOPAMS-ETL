"""Alert report: files stuck beyond the retry threshold.

A file is "stuck" once the downloader has given up on it for good this
cycle: download_attempts >= the same MAX_TOTAL_ATTEMPTS threshold
fetch_files_rows() in main.py uses to stop retrying, and it is still not
downloaded. No Slack/email integration exists for this project, so this
script does not page anyone by itself -- it produces a clear, actionable
breakdown and exits non-zero when something needs a human, so it can be
wired into cron with whatever notification path exists later
(`stuck_files_report.py || mail -s ... ops@...`, a webhook, etc.).

Exit codes:
  0  nothing needs attention (no stuck rows, or only PERMANENT ones --
     already a terminal, expected state)
  1  stuck TRANSIENT/UNKNOWN/unclassified rows exist -- these exhausted
     retries despite being, in principle, recoverable; worth a look
  2  stuck AUTH rows exist -- a credential/permission problem, not a bad
     file. Distinct code because this usually means every request in the
     run was failing the same way, not just these particular rows.

Usage:
    python3 stuck_files_report.py
    python3 stuck_files_report.py --out stuck_report.md
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

CURRENT_DIR = Path(__file__).resolve().parent
_REPO_ROOT = CURRENT_DIR.parents[1]
sys.path.insert(0, str(CURRENT_DIR))
sys.path.insert(0, str(_REPO_ROOT))

import psycopg2  # noqa: E402

from env_utils import first_env, get_int_env  # noqa: E402
from config import DB_CONFIG  # noqa: E402
from etl_files_media_server.error_classification import classify_stored_error  # noqa: E402

FILES_TABLE = first_env("FILES_TABLE", default="files")
# Must match main.py's FILES_MAX_TOTAL_ATTEMPTS default -- a file isn't
# "stuck" until the downloader itself has given up on retrying it.
MAX_TOTAL_ATTEMPTS = get_int_env("FILES_MAX_TOTAL_ATTEMPTS", 10)


def main() -> int:
    parser = argparse.ArgumentParser(description="Report files stuck beyond the retry threshold")
    parser.add_argument("--out", help="Also write the report to this path")
    parser.add_argument("--jsonl-out", help="Also write the affected file_ids to this JSONL path")
    args = parser.parse_args()

    conn = psycopg2.connect(**DB_CONFIG)
    conn.set_session(readonly=True, autocommit=False)
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT file_id, source_type, source_field, download_error, download_attempts
        FROM {FILES_TABLE}
        WHERE file_id IS NOT NULL
          AND has_field IS TRUE
          AND is_empty IS FALSE
          AND (is_downloaded IS FALSE OR is_downloaded IS NULL)
          AND download_attempts >= %s
        """,
        (MAX_TOTAL_ATTEMPTS,),
    )
    rows = cur.fetchall()
    conn.close()

    print(f"Stuck threshold: download_attempts >= {MAX_TOTAL_ATTEMPTS} (FILES_MAX_TOTAL_ATTEMPTS)")
    print(f"Stuck rows found: {len(rows)}")

    by_category = Counter()
    by_category_source = Counter()
    jsonl_records = []
    for file_id, source_type, source_field, download_error, attempts in rows:
        category = classify_stored_error(download_error)
        by_category[category] += 1
        by_category_source[(category, source_type, source_field)] += 1
        jsonl_records.append({
            "file_id": str(file_id), "source_type": source_type, "source_field": source_field,
            "download_error": download_error, "download_attempts": attempts, "category": category,
        })

    lines = [
        f"# Stuck-files report ({datetime.now(timezone.utc).isoformat()})",
        "",
        f"- Threshold: download_attempts >= {MAX_TOTAL_ATTEMPTS}",
        f"- Total stuck rows: {len(rows)}",
        "",
        "| Category | count |",
        "|---|---|",
    ]
    for category, count in sorted(by_category.items(), key=lambda kv: -kv[1]):
        lines.append(f"| {category} | {count} |")
    lines += ["", "| Category | source_type | source_field | count |", "|---|---|---|---|"]
    for (category, st, sf), count in sorted(by_category_source.items(), key=lambda kv: -kv[1]):
        lines.append(f"| {category} | {st} | {sf} | {count} |")
    report_text = "\n".join(lines)
    print("\n" + report_text)

    if args.out:
        Path(args.out).write_text(report_text, encoding="utf-8")
        print(f"\nReport written to {args.out}")
    if args.jsonl_out and jsonl_records:
        with open(args.jsonl_out, "w", encoding="utf-8") as f:
            for rec in jsonl_records:
                f.write(json.dumps(rec) + "\n")
        print(f"Affected file_ids written to {args.jsonl_out}")

    actionable_categories = {"TRANSIENT", "UNKNOWN", "NONE", "LEGACY_UNCLASSIFIED"}
    if by_category.get("AUTH", 0) > 0:
        print(f"\nALERT (exit 2): {by_category['AUTH']} stuck row(s) classified AUTH -- "
              f"check API credentials; this is likely affecting live requests too, not just these rows.")
        return 2
    actionable = sum(count for cat, count in by_category.items() if cat in actionable_categories)
    if actionable > 0:
        print(f"\nALERT (exit 1): {actionable} stuck row(s) are TRANSIENT/UNKNOWN/unclassified -- "
              f"these exhausted retries despite being potentially recoverable. Worth investigating "
              f"(see reprocess_permanent_errors.py for the read-only revalidation workflow).")
        return 1

    print("\nOK (exit 0): no stuck rows, or only PERMANENT ones (expected terminal state).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
