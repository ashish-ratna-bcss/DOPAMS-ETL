"""One-off correction: normalize 19 drug_extractions rows whose
primary_drug_name is stale garbled/abbreviated text that kb.drug_categories
already has a verified raw_name alias for, pointing to a real standard --
these rows just predate that alias (or an older resolution path wrote the
raw text through unnormalized) and were never re-resolved.

Found while auditing why 128 historical rows were still missing a
drug_origin after the 2026-12 backfill (_backfill_drug_origin_2026_12.py):
cross-checking those 128 primary_drug_name values against
kb.drug_categories.raw_name turned up these 19 as exact, already-verified
aliases -- not a judgment call, not a guess, just picking up a mapping the
KB already has on record.

    gunja / Gunja / GUNJA / Gunjayi (14 rows) -> Ganja
    DAB                             (2 rows)  -> Hashish/Weed Oil
    Booki                           (2 rows)  -> Poppy Straw/Derivatives
    Bhukki                          (1 row)   -> Poppy Straw/Derivatives

Only primary_drug_name, drug_category (recomputed via the existing
resolve_drug_category), and kb_match_tier change. raw_drug_name is left
untouched -- it is the literal text as originally witnessed, not something
this correction should rewrite. drug_origin is deliberately NOT set here;
rerun _backfill_drug_origin_2026_12.py afterward to pick these rows up
through the same already-verified logic as every other row, rather than
duplicating that logic here.

One change_log row per updated extraction_id. Before/after re-verified
inside the same open transaction; rolls back on any mismatch. Dry run by
default; --commit applies and commits.

Run (dry run, always safe):
    python etl3/diagnostics/_fix_stale_kb_alias_names_2026_12.py

Run (apply):
    python etl3/diagnostics/_fix_stale_kb_alias_names_2026_12.py --commit
"""
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from psycopg2.extras import execute_values

from etl3.db import connections
from etl3.enrichment.rules import resolve_drug_category

# extraction_id -> corrected primary_drug_name, per kb.drug_categories'
# own verified raw_name alias (confirmed live before writing this list).
CORRECTIONS = {
    "V2:ai:6a78a3a5481993a5f4d86371:1": "Poppy Straw/Derivatives",  # Bhukki
    "V1:ai:2032014120274:0": "Poppy Straw/Derivatives",             # Booki
    "V1:ai:2032014120274:1": "Poppy Straw/Derivatives",             # Booki
    "V2:ai:6ad39a8951e985474ef76b37:0": "Hashish/Weed Oil",         # DAB
    "V2:ai:6ad39a8951e985474ef76b37:1": "Hashish/Weed Oil",         # DAB
    "V1:ai:2022039040171:0": "Ganja",                               # gunja
    "V1:ai:2023032080196:0": "Ganja",                               # gunja
    "V1:ai:2024022050155:0": "Ganja",                               # gunja
    "V1:ai:2025005060199:0": "Ganja",                               # gunja
    "V1:ai:2044076190124:0": "Ganja",                               # gunja
    "V1:ai:2044082190117:0": "Ganja",                               # gunja
    "V1:ai:2024015180096:0": "Ganja",                               # Gunja
    "V1:ai:2024029100118:0": "Ganja",                               # Gunja
    "V1:ai:2024067070015:0": "Ganja",                               # GUNJA
    "V1:ai:2011014040059:0": "Ganja",                               # Gunjayi
    "V1:ai:2011020050107:0": "Ganja",                               # Gunjayi
    "V1:ai:2011020050135:0": "Ganja",                               # Gunjayi
    "V1:ai:2011021070004:0": "Ganja",                               # Gunjayi
    "V1:ai:2011057050008:0": "Ganja",                               # Gunjayi
}

EXPECTED_BEFORE = {
    "V2:ai:6a78a3a5481993a5f4d86371:1": "Bhukki",
    "V1:ai:2032014120274:0": "Booki", "V1:ai:2032014120274:1": "Booki",
    "V2:ai:6ad39a8951e985474ef76b37:0": "DAB", "V2:ai:6ad39a8951e985474ef76b37:1": "DAB",
    "V1:ai:2022039040171:0": "gunja", "V1:ai:2023032080196:0": "gunja",
    "V1:ai:2024022050155:0": "gunja", "V1:ai:2025005060199:0": "gunja",
    "V1:ai:2044076190124:0": "gunja", "V1:ai:2044082190117:0": "gunja",
    "V1:ai:2024015180096:0": "Gunja", "V1:ai:2024029100118:0": "Gunja",
    "V1:ai:2024067070015:0": "GUNJA",
    "V1:ai:2011014040059:0": "Gunjayi", "V1:ai:2011020050107:0": "Gunjayi",
    "V1:ai:2011020050135:0": "Gunjayi", "V1:ai:2011021070004:0": "Gunjayi",
    "V1:ai:2011057050008:0": "Gunjayi",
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

    mismatched = [
        eid for eid in ids
        if before[eid]["primary_drug_name"] != EXPECTED_BEFORE[eid]
    ]
    if mismatched:
        print(f"\n==> ABORT: primary_drug_name no longer matches the expected stale value "
              f"for {mismatched} -- something else already touched these rows.")
        for eid in mismatched:
            print(f"    {eid}: expected {EXPECTED_BEFORE[eid]!r}, found {before[eid]['primary_drug_name']!r}")
        conn.rollback(); conn.close(); raise SystemExit(1)

    already_has_origin = [eid for eid in ids if before[eid]["drug_origin"] is not None]
    if already_has_origin:
        print(f"\n==> ABORT: {len(already_has_origin)} rows already have a drug_origin set "
              f"-- unexpected, stop before overwriting anything: {already_has_origin}")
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
                    kb_match_tier = 'kb_alias_normalization_2026_12',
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
        or after[eid]["kb_match_tier"] != "kb_alias_normalization_2026_12"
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
