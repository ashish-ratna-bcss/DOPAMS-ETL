"""One-off correction: normalize 24 drug_extractions rows whose
primary_drug_name is documented slang/abbreviation for an existing
standard, for which 027_drug_categories_slang_aliases.sql just added a
new verified kb.drug_categories alias. Reviewed and explicitly approved
per-term before being added (interpretive, not literal typos like 026).

    Smack (1)                                   -> Heroin
    HAFEEM (1)                                  -> Opium
    MD (3)                                      -> Mephedrone
    OG (3), OG Drug (1)                         -> OG Ganja
    AMP (1), Amp (1)                            -> Amphetamine
    hemp (6), Hemp (2)                          -> Ganja Plant
    YABA (2), Yaba (1)                          -> Methamphetamine
    Bangu (1)                                   -> Ganja
    Buprenorphine 2mg & Naloxone 0.5mg
      Sublingual Tablets IP (1)                 -> Buprenorphine

Same pattern as the two prior fix scripts: only primary_drug_name,
drug_category, kb_match_tier change; raw_drug_name untouched; drug_origin
left for a rerun of _backfill_drug_origin_2026_12.py afterward.

Run (dry run, always safe):
    python etl3/diagnostics/_fix_slang_variants_2026_12.py

Run (apply):
    python etl3/diagnostics/_fix_slang_variants_2026_12.py --commit
"""
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from psycopg2.extras import execute_values

from etl3.db import connections
from etl3.enrichment.rules import resolve_drug_category

CORRECTIONS = {
    "V2:ai:6b1431f4f93935a1c7f3f782:0": "Heroin",        # Smack
    "V1:ai:2069007210147:0": "Opium",                    # HAFEEM
    "V2:ai:68801c19ae7c3a4fbfba020e:0": "Mephedrone",    # MD
    "V2:ai:68801c19ae7c3a4fbfba020e:1": "Mephedrone",    # MD
    "V2:ai:68801c19ae7c3a4fbfba020e:2": "Mephedrone",    # MD
    "V2:ai:67cc55be417fa958afe99bdf:0": "OG Ganja",      # OG
    "V2:ai:6a81dfa7679d634c8aa278fb:0": "OG Ganja",      # OG
    "V2:ai:6a81dfa7679d634c8aa278fb:2": "OG Ganja",      # OG
    "V2:ai:68b2aece057183272edc29aa:0": "OG Ganja",      # OG Drug
    "V2:ai:69fd672f03a5224fbd8498c1:0": "Amphetamine",   # Amp
    "V2:ai:6aeab4b379e604f0c293f82b:4": "Amphetamine",   # AMP
    "V1:ai:2011001030145:0": "Ganja Plant",              # hemp
    "V1:ai:2011001050174:0": "Ganja Plant",              # hemp
    "V1:ai:2011001120069:0": "Ganja Plant",              # hemp
    "V1:ai:2011016020090:0": "Ganja Plant",              # hemp
    "V1:ai:2011065090096:0": "Ganja Plant",              # hemp
    "V1:ai:2022022040011:0": "Ganja Plant",              # hemp
    "V1:ai:2011015060018:0": "Ganja Plant",              # Hemp
    "V1:ai:2011076020053:0": "Ganja Plant",              # Hemp
    "V1:ai:2023033180217:1": "Methamphetamine",          # YABA
    "V1:ai:2060015190016:1": "Methamphetamine",          # YABA
    "V1:ai:2022042200096:0": "Methamphetamine",          # Yaba
    "V2:ai:69a57d856343bfddc459ccb4:0": "Ganja",         # Bangu
    "V2:ai:6b11b35f9f71bdc856aff0c7:0": "Buprenorphine", # Buprenorphine+Naloxone combo
}
EXPECTED_BEFORE = {
    "V2:ai:6b1431f4f93935a1c7f3f782:0": "Smack",
    "V1:ai:2069007210147:0": "HAFEEM",
    "V2:ai:68801c19ae7c3a4fbfba020e:0": "MD", "V2:ai:68801c19ae7c3a4fbfba020e:1": "MD",
    "V2:ai:68801c19ae7c3a4fbfba020e:2": "MD",
    "V2:ai:67cc55be417fa958afe99bdf:0": "OG", "V2:ai:6a81dfa7679d634c8aa278fb:0": "OG",
    "V2:ai:6a81dfa7679d634c8aa278fb:2": "OG", "V2:ai:68b2aece057183272edc29aa:0": "OG Drug",
    "V2:ai:69fd672f03a5224fbd8498c1:0": "Amp", "V2:ai:6aeab4b379e604f0c293f82b:4": "AMP",
    "V1:ai:2011001030145:0": "hemp", "V1:ai:2011001050174:0": "hemp",
    "V1:ai:2011001120069:0": "hemp", "V1:ai:2011016020090:0": "hemp",
    "V1:ai:2011065090096:0": "hemp", "V1:ai:2022022040011:0": "hemp",
    "V1:ai:2011015060018:0": "Hemp", "V1:ai:2011076020053:0": "Hemp",
    "V1:ai:2023033180217:1": "YABA", "V1:ai:2060015190016:1": "YABA",
    "V1:ai:2022042200096:0": "Yaba",
    "V2:ai:69a57d856343bfddc459ccb4:0": "Bangu",
    "V2:ai:6b11b35f9f71bdc856aff0c7:0": "Buprenorphine 2mg & Naloxone 0.5mg Sublingual Tablets IP",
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
                    kb_match_tier = 'slang_alias_norm_2026_12',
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
        or after[eid]["kb_match_tier"] != "slang_alias_norm_2026_12"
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
