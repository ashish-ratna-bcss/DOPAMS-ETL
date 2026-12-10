"""One-off historical backfill: populate drug_extractions.drug_origin for
existing rows from the now-seeded kb.drug_origins table (migrations
023/024/025, 2026-12).

New enrichment already sets drug_origin automatically going forward
(DrugKB.resolve_origin wired into project._drug_row / DRUG_COLUMNS). This
script is only for the historical rows written before kb.drug_origins
existed, which were committed to the client as "stay NULL until
re-enriched" at the time -- the client then asked for a one-shot backfill
instead of waiting for re-enrichment.

Scope, deliberately narrow:
  - Only touches drug_extractions.drug_origin, and only where it is
    currently NULL. A row that already has an origin (e.g. from new
    enrichment since 023 was applied) is never touched.
  - Matches on lower(trim(primary_drug_name)) = lower(trim(standard_name)),
    the same case-insensitive-exact rule DrugKB.resolve_origin uses.
  - Does not touch raw_drug_name, primary_drug_name, drug_category,
    quantities, or any other column. Does not call the AI model. Does not
    create or delete any drug_extractions row.
  - Rows with primary_drug_name NULL, or naming one of the 6 standards
    deliberately left unmapped (RAW MATERIALS, Raw Material, Toddy
    (Adulterated/Spurious), Unidentified Substance, Unknown,
    Hexamethylenetetramine), or naming unnormalized legacy text that was
    never resolved to any of the 52 KB standards at all (e.g. "gunja",
    "hemp", "Amber") correctly stay NULL -- there is nothing to map them
    to, and this script does not guess.

One bulk UPDATE ... FROM ... RETURNING inside a single transaction (not a
Python per-row loop -- this touches ~30k+ rows), one change_log row per
updated extraction_id, before/after re-verification inside the same still-
open transaction, rollback on any mismatch. Idempotent: a rerun after
commit matches zero rows (the WHERE drug_origin IS NULL guard). Dry run by
default; --commit applies and commits.

Run (dry run, always safe):
    python etl3/diagnostics/_backfill_drug_origin_2026_12.py

Run (apply):
    python etl3/diagnostics/_backfill_drug_origin_2026_12.py --commit
"""
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from psycopg2.extras import execute_values

from etl3.db import connections

# Standards deliberately left unmapped by the client-approved taxonomy --
# used only to label the "stays NULL" breakdown in the report, never to
# decide behavior (the SQL WHERE clause alone decides what gets updated).
DELIBERATELY_UNMAPPED_STANDARDS = {
    "RAW MATERIALS", "Raw Material", "Toddy (Adulterated/Spurious)",
    "Unidentified Substance", "Unknown", "Hexamethylenetetramine",
}


def _insert_change_log(cur, entries):
    if not entries:
        return
    execute_values(
        cur,
        """
        INSERT INTO change_log
            (entity, unified_id, field, old_value, new_value, observed_at,
             source_system, source_run_id, change_classification)
        VALUES %s
        """,
        entries,
        template="(%s, %s, %s, %s, %s, now(), %s, %s, %s)",
    )


def _survey(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM drug_extractions")
        total = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM drug_extractions WHERE drug_origin IS NOT NULL")
        already_set = cur.fetchone()[0]
        cur.execute(
            """
            SELECT count(*) FROM drug_extractions de
            JOIN kb.drug_origins o
              ON lower(trim(de.primary_drug_name)) = lower(trim(o.standard_name))
            WHERE de.drug_origin IS NULL
            """
        )
        will_update = cur.fetchone()[0]
        cur.execute(
            """
            SELECT count(*) FROM drug_extractions de
            WHERE de.drug_origin IS NULL AND de.primary_drug_name IS NULL
            """
        )
        stays_null_no_primary = cur.fetchone()[0]
        cur.execute(
            """
            SELECT count(*) FROM drug_extractions de
            WHERE de.drug_origin IS NULL
              AND de.primary_drug_name = ANY(%s)
            """,
            (list(DELIBERATELY_UNMAPPED_STANDARDS),),
        )
        stays_null_deliberate = cur.fetchone()[0]
        cur.execute(
            """
            SELECT count(*) FROM drug_extractions de
            WHERE de.drug_origin IS NULL
              AND de.primary_drug_name IS NOT NULL
              AND de.primary_drug_name != ALL(%s)
              AND NOT EXISTS (
                  SELECT 1 FROM kb.drug_origins o
                  WHERE lower(trim(de.primary_drug_name)) = lower(trim(o.standard_name))
              )
            """,
            (list(DELIBERATELY_UNMAPPED_STANDARDS),),
        )
        stays_null_orphan_unnormalized = cur.fetchone()[0]
    return {
        "total": total,
        "already_set": already_set,
        "will_update": will_update,
        "stays_null_no_primary": stays_null_no_primary,
        "stays_null_deliberate": stays_null_deliberate,
        "stays_null_orphan_unnormalized": stays_null_orphan_unnormalized,
    }


def main():
    commit = "--commit" in sys.argv[1:]
    print(f"Mode: {'COMMIT' if commit else 'DRY RUN (default)'}")
    run_id = str(uuid.uuid4())
    print(f"run_id = {run_id}")

    conn = connections.get_unified_connection()
    before = _survey(conn)
    print("\n== BEFORE ==")
    for k, v in before.items():
        print(f"  {k}: {v}")

    expected_unchanged = before["total"] - before["already_set"] - before["will_update"]
    if expected_unchanged != (
        before["stays_null_no_primary"] + before["stays_null_deliberate"]
        + before["stays_null_orphan_unnormalized"]
    ):
        print("\n==> ABORT: breakdown of rows staying NULL does not reconcile with the total. "
              "Not safe to proceed without understanding the discrepancy.")
        conn.rollback()
        conn.close()
        raise SystemExit(1)

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE drug_extractions de
            SET drug_origin = o.drug_origin,
                enrichment_run_id = %(run_id)s,
                computed_at = now()
            FROM kb.drug_origins o
            WHERE lower(trim(de.primary_drug_name)) = lower(trim(o.standard_name))
              AND de.drug_origin IS NULL
            RETURNING de.extraction_id, de.crime_id, de.source_system, de.primary_drug_name, de.drug_origin
            """,
            {"run_id": run_id},
        )
        updated_rows = cur.fetchall()
        log_rows = [
            ("drug_extraction", eid, "drug_origin", None, origin, source_system, run_id, "business_change")
            for eid, crime_id, source_system, primary, origin in updated_rows
        ]
        _insert_change_log(cur, log_rows)

    after = _survey(conn)
    print("\n== AFTER (same open transaction) ==")
    for k, v in after.items():
        print(f"  {k}: {v}")

    from collections import Counter
    origin_breakdown = Counter(origin for *_, origin in updated_rows)
    print(f"\nRows updated: {len(updated_rows)} (expected {before['will_update']})")
    print(f"  by origin: {dict(origin_breakdown)}")
    print(f"change_log rows staged: {len(log_rows)}")

    ok = (
        len(updated_rows) == before["will_update"]
        and after["already_set"] == before["already_set"] + len(updated_rows)
        and after["will_update"] == 0
        and after["stays_null_no_primary"] == before["stays_null_no_primary"]
        and after["stays_null_deliberate"] == before["stays_null_deliberate"]
        and after["stays_null_orphan_unnormalized"] == before["stays_null_orphan_unnormalized"]
        and after["total"] == before["total"]
    )
    if not ok:
        print("\n==> ABORT: post-update verification failed (counts do not match expectations).")
        conn.rollback()
        conn.close()
        raise SystemExit(1)

    print("\n==> Verified: exactly the expected rows were updated, nothing else moved, "
          "all previously-NULL-by-design rows are still NULL.")

    if not commit:
        print("\n==> DRY RUN only (no --commit). Rolling back, nothing written.")
        conn.rollback()
    else:
        conn.commit()
        print(f"\n==> COMMITTED. run_id={run_id}")
    conn.close()


if __name__ == "__main__":
    main()
