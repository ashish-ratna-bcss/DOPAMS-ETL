"""One-off correction: normalize 9 drug_extractions rows whose
primary_drug_name is an unambiguous phonetic misspelling/typo of an
existing standard, for which 026_drug_categories_new_aliases.sql just
added a new verified kb.drug_categories alias.

    GAAJA / GUNJAI / Gajai / Gajna / Gamjayi / Gauja / ghanjai (7 rows) -> Ganja
    Cheraas                                                  (1 row)  -> Charas
    Herion                                                    (1 row)  -> Heroin

Same pattern as _fix_stale_kb_alias_names_2026_12.py: only
primary_drug_name, drug_category, kb_match_tier change; raw_drug_name
untouched; drug_origin deliberately left for a rerun of
_backfill_drug_origin_2026_12.py afterward.

Run (dry run, always safe):
    python etl3/diagnostics/_fix_new_alias_variants_2026_12.py

Run (apply):
    python etl3/diagnostics/_fix_new_alias_variants_2026_12.py --commit
"""
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from psycopg2.extras import execute_values

from etl3.db import connections
from etl3.enrichment.rules import resolve_drug_category

CORRECTIONS = {
    "V1:ai:2028045060064:0": "Ganja",    # GAAJA
    "V1:ai:2011018020126:0": "Ganja",    # GUNJAI
    "V1:ai:2030018020001:0": "Ganja",    # Gajai
    "V1:ai:2044001210144:0": "Ganja",    # Gajna
    "V1:ai:2011068050004:0": "Ganja",    # Gamjayi
    "V1:ai:2024061040027:0": "Ganja",    # Gauja
    "V1:ai:2028025930210:0": "Ganja",    # ghanjai
    "V1:ai:2036067210172:1": "Charas",   # Cheraas
    "V1:ai:2023055180049:4": "Heroin",   # Herion
}
EXPECTED_BEFORE = {
    "V1:ai:2028045060064:0": "GAAJA", "V1:ai:2011018020126:0": "GUNJAI",
    "V1:ai:2030018020001:0": "Gajai", "V1:ai:2044001210144:0": "Gajna",
    "V1:ai:2011068050004:0": "Gamjayi", "V1:ai:2024061040027:0": "Gauja",
    "V1:ai:2028025930210:0": "ghanjai", "V1:ai:2036067210172:1": "Cheraas",
    "V1:ai:2023055180049:4": "Herion",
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
                    kb_match_tier = 'new_kb_alias_2026_12',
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
        or after[eid]["kb_match_tier"] != "new_kb_alias_2026_12"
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
