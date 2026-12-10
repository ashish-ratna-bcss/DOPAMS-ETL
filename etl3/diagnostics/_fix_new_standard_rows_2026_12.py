"""One-off correction: normalize 14 drug_extractions rows to the 5 new
standards added in 028_drug_categories_new_standards.sql +
029_drug_origins_new_standards.sql (Khat, GHB, DMT, Synthetic Cathinones,
Pregabalin) -- real drugs that previously had no standard_name in the KB
at all. Approved per-item before the standards were created.

    Khat leaves/khat leaves (5), Kath saplings (1)          -> Khat
    GHB (1), Gamma Hydroxy butyrate (1), Gamma Hydoxy
      Bueterate (1)                                          -> GHB
    DMT (1), DMT (Changa) (2)                                -> DMT
    Bath salt (Synthetic Cathinones) (1)                     -> Synthetic Cathinones
    LYRICA (1)                                                -> Pregabalin

Same pattern as the three prior fix scripts: only primary_drug_name,
drug_category, kb_match_tier change; raw_drug_name untouched; drug_origin
left for a rerun of _backfill_drug_origin_2026_12.py afterward.

Run (dry run, always safe):
    python etl3/diagnostics/_fix_new_standard_rows_2026_12.py

Run (apply):
    python etl3/diagnostics/_fix_new_standard_rows_2026_12.py --commit
"""
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from psycopg2.extras import execute_values

from etl3.db import connections
from etl3.enrichment.rules import resolve_drug_category

CORRECTIONS = {
    "V1:ai:2022004180373:0": "Synthetic Cathinones",  # Bath salt (Synthetic Cathinones)
    "V1:ai:2023087220164:0": "DMT",                    # DMT
    "V1:ai:2023087220164:1": "DMT",                    # DMT (Changa)
    "V1:ai:2023087220164:2": "DMT",                    # DMT (Changa)
    "V1:ai:2022045180075:0": "GHB",                     # Gamma Hydoxy Bueterate
    "V1:ai:2028060180016:0": "GHB",                     # Gamma Hydroxy butyrate
    "V1:ai:2023065220468:0": "GHB",                     # GHB
    "V1:ai:2023045110260:0": "Khat",                    # Kath saplings
    "V1:ai:2023032100443:0": "Khat",                    # khat leaves
    "V1:ai:2023003120061:0": "Khat",                    # Khat leaves
    "V1:ai:2023003130107:0": "Khat",                    # Khat leaves
    "V1:ai:2023041140187:0": "Khat",                    # Khat leaves
    "V1:ai:2023041140489:0": "Khat",                    # Khat leaves
    "V1:ai:2022036210543:1": "Pregabalin",              # LYRICA
}
EXPECTED_BEFORE = {
    "V1:ai:2022004180373:0": "Bath salt (Synthetic Cathinones)",
    "V1:ai:2023087220164:0": "DMT",
    "V1:ai:2023087220164:1": "DMT (Changa)", "V1:ai:2023087220164:2": "DMT (Changa)",
    "V1:ai:2022045180075:0": "Gamma Hydoxy Bueterate",
    "V1:ai:2028060180016:0": "Gamma Hydroxy butyrate",
    "V1:ai:2023065220468:0": "GHB",
    "V1:ai:2023045110260:0": "Kath saplings",
    "V1:ai:2023032100443:0": "khat leaves",
    "V1:ai:2023003120061:0": "Khat leaves", "V1:ai:2023003130107:0": "Khat leaves",
    "V1:ai:2023041140187:0": "Khat leaves", "V1:ai:2023041140489:0": "Khat leaves",
    "V1:ai:2022036210543:1": "LYRICA",
}


def _insert_change_log(cur, entries):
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


def _snapshot(conn, ids):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT extraction_id, source_system, primary_drug_name, drug_category, kb_match_tier, drug_origin "
            "FROM drug_extractions WHERE extraction_id = ANY(%s)",
            (ids,),
        )
        cols = [d.name for d in cur.description]
        return {row[0]: dict(zip(cols, row)) for row in cur.fetchall()}


def main():
    commit = "--commit" in sys.argv[1:]
    print(f"Mode: {'COMMIT' if commit else 'DRY RUN (default)'}")
    run_id = str(uuid.uuid4())
    print(f"run_id = {run_id}")

    ids = list(CORRECTIONS)
    conn = connections.get_unified_connection()
    before = _snapshot(conn, ids)

    missing = [eid for eid in ids if eid not in before]
    if missing:
        print(f"\n==> ABORT: {len(missing)} expected rows not found: {missing}")
        conn.rollback(); conn.close(); raise SystemExit(1)

    mismatched = [eid for eid in ids if before[eid]["primary_drug_name"] != EXPECTED_BEFORE[eid]]
    if mismatched:
        print(f"\n==> ABORT: primary_drug_name no longer matches the expected stale value for {mismatched}")
        conn.rollback(); conn.close(); raise SystemExit(1)

    already_has_origin = [eid for eid in ids if before[eid]["drug_origin"] is not None]
    if already_has_origin:
        print(f"\n==> ABORT: {len(already_has_origin)} rows already have a drug_origin set: {already_has_origin}")
        conn.rollback(); conn.close(); raise SystemExit(1)

    print(f"\n{len(ids)} rows confirmed present with the expected stale name:")
    log_rows = []
    with conn.cursor() as cur:
        for eid, new_primary in CORRECTIONS.items():
            row = before[eid]
            new_category = resolve_drug_category(new_primary)
            print(f"  {eid}: {row['primary_drug_name']!r} -> {new_primary!r} "
                  f"(category {row['drug_category']!r} -> {new_category!r})")
            cur.execute(
                """
                UPDATE drug_extractions
                SET primary_drug_name = %s, drug_category = %s,
                    kb_match_tier = 'new_standard_added_2026_12',
                    enrichment_run_id = %s, computed_at = now()
                WHERE extraction_id = %s
                """,
                (new_primary, new_category, run_id, eid),
            )
            log_rows.append((
                "drug_extraction", eid, "primary_drug_name",
                row["primary_drug_name"], new_primary,
                row["source_system"], run_id, "business_change",
            ))
        _insert_change_log(cur, log_rows)

    after = _snapshot(conn, ids)
    bad = [
        eid for eid, new_primary in CORRECTIONS.items()
        if after[eid]["primary_drug_name"] != new_primary
        or after[eid]["drug_category"] != resolve_drug_category(new_primary)
        or after[eid]["kb_match_tier"] != "new_standard_added_2026_12"
    ]
    if bad or len(after) != len(ids):
        print(f"\n==> ABORT: verification failed for {bad}")
        conn.rollback(); conn.close(); raise SystemExit(1)

    print(f"\n==> Verified: all {len(ids)} rows corrected, {len(log_rows)} change_log entries staged.")
    print("    drug_origin intentionally left untouched here -- rerun "
          "_backfill_drug_origin_2026_12.py next to pick these up.")

    if not commit:
        print("\n==> DRY RUN only (no --commit). Rolling back, nothing written.")
        conn.rollback()
    else:
        conn.commit()
        print(f"\n==> COMMITTED. run_id={run_id}")
    conn.close()


if __name__ == "__main__":
    main()
