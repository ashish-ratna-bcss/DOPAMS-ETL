"""One-off correction: normalize 12 drug_extractions rows whose
primary_drug_name is a generic, non-specific placeholder (it names no
particular substance at all) to the project's existing
"Unidentified Substance" sentinel -- the same rule already established
and approved in the 2026-11 ticket (physical seizure established,
identity not resolvable -> Unidentified Substance, never a guess).

    contraband narcotic drug, drgger, energy pills, Narcotic substances,
    Narotiks (x3), other drug, Other/Unidentified (x3), Tablet Powder

These rows already exist as drug_extractions rows, which only happens
when a physical item was actually extracted -- the gap here is purely
that the stored name never named anything specific, not that no seizure
occurred. This does not invent a drug identity; it applies the project's
own designated placeholder for exactly this situation.

drug_origin is correctly left NULL -- Unidentified Substance is one of
the 6 standards deliberately excluded from kb.drug_origins by design (no
backfill rerun needed or possible for these rows).

Run (dry run, always safe):
    python etl3/diagnostics/_fix_generic_labels_2026_12.py

Run (apply):
    python etl3/diagnostics/_fix_generic_labels_2026_12.py --commit
"""
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from psycopg2.extras import execute_values

from etl3.db import connections
from etl3.enrichment import kb as drug_kb
from etl3.enrichment.rules import resolve_drug_category

TARGET_IDS = [
    "V2:ai:642e97cad9e362f320124bf5:1",   # contraband narcotic drug
    "V1:ai:2023071060158:1",              # drgger
    "V1:ai:2030072220035:1",              # energy pills
    "V2:ai:663a13b7e029908749388ae8:1",   # Narcotic substances
    "V1:ai:2011002050112:0",              # Narotiks
    "V1:ai:2011002050112:1",              # Narotiks
    "V1:ai:2011002050112:2",              # Narotiks
    "V1:ai:2022048190174:2",              # other drug
    "V2:ai:6a736ca09303e50aa1d5459f:1",   # Other/Unidentified
    "V1:ai:2022055220790:3",              # Other/Unidentified
    "V2:ai:6a5003decc53af10614e447b:0",   # Other/Unidentified
    "V1:ai:2023068210370:1",              # Tablet Powder
]
EXPECTED_BEFORE = {
    "V2:ai:642e97cad9e362f320124bf5:1": "contraband narcotic drug",
    "V1:ai:2023071060158:1": "drgger",
    "V1:ai:2030072220035:1": "energy pills",
    "V2:ai:663a13b7e029908749388ae8:1": "Narcotic substances",
    "V1:ai:2011002050112:0": "Narotiks", "V1:ai:2011002050112:1": "Narotiks",
    "V1:ai:2011002050112:2": "Narotiks",
    "V1:ai:2022048190174:2": "other drug",
    "V2:ai:6a736ca09303e50aa1d5459f:1": "Other/Unidentified",
    "V1:ai:2022055220790:3": "Other/Unidentified",
    "V2:ai:6a5003decc53af10614e447b:0": "Other/Unidentified",
    "V1:ai:2023068210370:1": "Tablet Powder",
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

    new_primary = drug_kb.UNIDENTIFIED_SUBSTANCE
    new_category = resolve_drug_category(new_primary)

    conn = connections.get_unified_connection()
    before = _snapshot(conn, TARGET_IDS)

    missing = [eid for eid in TARGET_IDS if eid not in before]
    if missing:
        print(f"\n==> ABORT: {len(missing)} expected rows not found: {missing}")
        conn.rollback(); conn.close(); raise SystemExit(1)

    mismatched = [eid for eid in TARGET_IDS if before[eid]["primary_drug_name"] != EXPECTED_BEFORE[eid]]
    if mismatched:
        print(f"\n==> ABORT: primary_drug_name no longer matches the expected stale value for {mismatched}")
        conn.rollback(); conn.close(); raise SystemExit(1)

    already_has_origin = [eid for eid in TARGET_IDS if before[eid]["drug_origin"] is not None]
    if already_has_origin:
        print(f"\n==> ABORT: {len(already_has_origin)} rows already have a drug_origin set: {already_has_origin}")
        conn.rollback(); conn.close(); raise SystemExit(1)

    print(f"\n{len(TARGET_IDS)} rows confirmed present with the expected generic label:")
    log_rows = []
    with conn.cursor() as cur:
        for eid in TARGET_IDS:
            row = before[eid]
            print(f"  {eid}: {row['primary_drug_name']!r} -> {new_primary!r}")
            cur.execute(
                """
                UPDATE drug_extractions
                SET primary_drug_name = %s, drug_category = %s,
                    kb_match_tier = 'generic_label_norm_2026_12',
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

    after = _snapshot(conn, TARGET_IDS)
    bad = [
        eid for eid in TARGET_IDS
        if after[eid]["primary_drug_name"] != new_primary
        or after[eid]["drug_category"] != new_category
        or after[eid]["kb_match_tier"] != "generic_label_norm_2026_12"
        or after[eid]["drug_origin"] is not None
    ]
    if bad or len(after) != len(TARGET_IDS):
        print(f"\n==> ABORT: verification failed for {bad}")
        conn.rollback(); conn.close(); raise SystemExit(1)

    print(f"\n==> Verified: all {len(TARGET_IDS)} rows corrected to {new_primary!r}, "
          f"drug_origin correctly still NULL, {len(log_rows)} change_log entries staged.")

    if not commit:
        print("\n==> DRY RUN only (no --commit). Rolling back, nothing written.")
        conn.rollback()
    else:
        conn.commit()
        print(f"\n==> COMMITTED. run_id={run_id}")
    conn.close()


if __name__ == "__main__":
    main()
