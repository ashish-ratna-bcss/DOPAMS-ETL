"""Client Natural / Synthetic / Semi-Synthetic origin taxonomy.

Run: python etl3/tests/test_drug_origin.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from etl3.db import connections
from etl3.enrichment.kb import UNIDENTIFIED_SUBSTANCE, DrugKB, load_drug_kb
from etl3.enrichment.project import _drug_row, _unidentified_substance_row
from etl3.enrichment.rules import resolve_drug_category


def check(label, fn):
    try:
        fn()
        print(f"[PASS] {label}")
    except Exception as exc:
        print(f"[FAIL] {label}: {type(exc).__name__}: {exc}")
        raise


SAMPLE_ORIGINS = {
    "Ganja": "Natural",
    "Ganja Chocolates": "Natural",
    "Charas": "Natural",
    "Hashish/Weed Oil": "Natural",
    "MDMA": "Synthetic",
    "Ecstasy": "Synthetic",
    "Methamphetamine": "Synthetic",
    "LSD": "Synthetic",
    "Heroin": "Semi-Synthetic",
    "Cocaine": "Semi-Synthetic",
    "Opium": "Semi-Synthetic",
    "Morphine": "Semi-Synthetic",
    "Codeine Syrup": "Semi-Synthetic",
}


def _kb():
    items = [(k.lower(), k) for k in SAMPLE_ORIGINS]
    return DrugKB(items, ignore_terms=["drugs", "pills"], origins=SAMPLE_ORIGINS)


def test_resolve_origin_local():
    kb = _kb()
    assert kb.resolve_origin("Ganja") == "Natural"
    assert kb.resolve_origin("ganja") == "Natural"
    assert kb.resolve_origin("Heroin") == "Semi-Synthetic"
    assert kb.resolve_origin("MDMA") == "Synthetic"
    assert kb.resolve_origin(UNIDENTIFIED_SUBSTANCE) is None
    assert kb.resolve_origin(None) is None
    assert kb.resolve_origin("RAW MATERIALS") is None


def test_drug_row_sets_origin_and_keeps_pharmacological():
    kb = _kb()
    row = _drug_row(
        "V2:t:1", "C1", "V2", "v2_property", "p1",
        "ganja", 1, "kg", 0, kb.items, drug_kb_obj=kb,
    )
    assert row is not None
    assert row["primary_drug_name"] == "Ganja"
    assert row["drug_origin"] == "Natural"
    assert row["drug_category"] == "Cannabis"

    heroin = _drug_row(
        "V2:t:2", "C1", "V2", "v2_property", "p2",
        "heroin", 10, "g", 0, kb.items, drug_kb_obj=kb,
    )
    assert heroin["drug_origin"] == "Semi-Synthetic"
    assert heroin["drug_category"] == "Opioid"

    mdma = _drug_row(
        "V2:t:3", "C1", "V2", "v2_property", "p3",
        "mdma", 1, "g", 0, kb.items, drug_kb_obj=kb,
    )
    assert mdma["drug_origin"] == "Synthetic"
    assert mdma["drug_category"] == "Stimulant"


def test_unidentified_origin_null():
    assert resolve_drug_category(UNIDENTIFIED_SUBSTANCE) == "Unidentified"
    row = _unidentified_substance_row(
        "V2:ai:C1:0", "C1", "V2", "C1", 100, "g", 0,
    )
    assert row["drug_origin"] is None
    assert row["drug_category"] == "Unidentified"


def test_db_origins_seeded():
    conn = connections.get_unified_connection(readonly=True)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT drug_origin, COUNT(*)
                FROM kb.drug_origins
                GROUP BY 1
                ORDER BY 1
                """
            )
            counts = {origin: n for origin, n in cur.fetchall()}
        assert counts.get("Natural", 0) >= 9
        assert counts.get("Synthetic", 0) >= 9
        assert counts.get("Semi-Synthetic", 0) >= 6

        kb = load_drug_kb(conn, include_static_extras=False)
        assert kb.resolve_origin("Ganja") == "Natural"
        assert kb.resolve_origin("Heroin") == "Semi-Synthetic"
        assert kb.resolve_origin("MDMA") == "Synthetic"
        assert kb.resolve_origin(UNIDENTIFIED_SUBSTANCE) is None

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1 FROM information_schema.columns
                WHERE table_schema='public' AND table_name='drug_extractions'
                  AND column_name='drug_origin'
                """
            )
            assert cur.fetchone(), "drug_extractions.drug_origin missing"
    finally:
        conn.close()


def test_no_public_drug_origins_view():
    conn = connections.get_unified_connection(readonly=True)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1 FROM pg_views
                WHERE schemaname='public' AND viewname='drug_origins'
                """
            )
            assert cur.fetchone() is None
            cur.execute(
                """
                SELECT table_schema FROM information_schema.tables
                WHERE table_name='drug_origins'
                """
            )
            schemas = {r[0] for r in cur.fetchall()}
            assert schemas == {"kb"}
    finally:
        conn.close()


if __name__ == "__main__":
    check("resolve_origin_local", test_resolve_origin_local)
    check("drug_row_origin_and_pharma", test_drug_row_sets_origin_and_keeps_pharmacological)
    check("unidentified_origin_null", test_unidentified_origin_null)
    check("db_origins_seeded", test_db_origins_seeded)
    check("no_public_drug_origins_view", test_no_public_drug_origins_view)
    print("All drug_origin checks passed.")
