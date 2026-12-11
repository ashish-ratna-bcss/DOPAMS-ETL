"""Enrichment driver.

Reads *_source observations already stored in the unified write target
(dopams_cctns_v2 for the enhanced build). Geography and drug KB lookups use
local kb.* tables on that same database. It does not update *_unified CCTNS
columns and never connects to dev-2 at runtime.
"""
import json
import os
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

from etl3.db import connections
from etl3.enrichment import kb as drug_kb
from etl3.enrichment.address import load_geo_kb
from etl3.enrichment.accused_facts import (
    apply_v1_code_type_and_ccl_numbering,
    build_roster_for_prompt,
    enrich_existing_accused,
    map_v1_dossier_identity,
    _compose_address,
    normalize_address_segments,
)
from etl3.merger.accused_split import (
    build_split_rows,
    diff_superseded_children,
    existing_active_children,
    supersede_children,
    supersede_parent_if_unset,
    unsupersede_parent_if_set,
    write_split_rows,
)
from etl3.enrichment.ai import (
    AIExtractionError,
    OllamaAccusedClient,
    OllamaDrugClient,
    ai_settings,
    configure_ollama_parallel,
    extract_accused_with_retry,
    extract_with_retry,
    last_inference_latency_sec,
)
from etl3.enrichment.persist import as_json, record_ai_attempt, replace_provenance, upsert_rows
from etl3.enrichment.project import (
    ai_drug_rows,
    arrest_row,
    crime_row,
    drug_rows_from_sources,
    person_row,
    _hash,
)
from etl3.merger import current_state as cs

DRUG_COLUMNS = [
    "extraction_id", "crime_id", "source_system", "provenance", "source_record_id",
    "raw_drug_name", "primary_drug_name", "drug_form", "drug_category", "drug_origin",
    "raw_quantity", "raw_unit", "weight_g", "weight_kg", "volume_ml", "volume_l",
    "count_total", "seizure_worth", "is_commercial", "confidence_score", "kb_match_tier",
    "input_hash",
]

DRUG_FINDING_COLUMNS = ["crime_id", "source_system", "status", "method", "input_hash"]

# Exact crime-level classification strings (section 8/9 of the brief-facts
# accuracy spec). "No drug Found" uses the mandated exact casing.
DRUG_FOUND = "Drug found"
NO_DRUG_FOUND = "No drug Found"

ACCUSED_COLUMNS = [
    "accused_id", "source_system", "accused_category", "role_in_crime",
    "accused_type", "accused_type_method", "accused_code", "person_id",
    "age", "alias_name", "gender", "occupation", "address", "phone_numbers",
    "status", "is_ccl", "key_details", "field_sources", "input_hash",
]


def _payload(value):
    if isinstance(value, str):
        return json.loads(value)
    return value or {}


def _latest(conn, table, source_system, source_table=None):
    rows = cs.fetch_latest_by_record_id(conn, table, source_system, source_table)
    return [(record_id, _payload(payload)) for record_id, _run, _c, _m, payload, _i in rows]


def _pairs(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def _crime_enrichment(conn, run_id):
    rows = []
    known = {row[0] for row in _pairs(conn, "SELECT crime_id FROM crimes_unified")}
    for source_system in ("V1", "V2"):
        for record_id, payload in _latest(conn, "crimes_source", source_system):
            crime_id = payload.get("fir_reg_num") if source_system == "V1" else payload.get("crime_id")
            if crime_id not in known:
                continue
            rows.append(crime_row(source_system, crime_id, payload))
    return upsert_rows(
        conn, "crime_enrichment", "crime_id", rows,
        ["crime_id", "source_system", "class_classification", "classification_method",
         "case_status_raw", "case_status_normalized", "case_status_method", "input_hash"],
        run_id, "crime_enrichment",
    )


def _name_identity_settings():
    """Feature flag gating whether the name_identified/unidentified_reason/
    extracted_role_hint/extracted_nationality_hint/review_flags signals
    from etl3.enrichment.names.clean_person_names() are persisted to
    person_enrichment.

    Disabled by default (ETL3_NAME_IDENTITY_FIELDS_ENABLED != '1') -- the
    exact same convention _multi_accused_settings()/migration 018 already
    established. Requires migration 022_person_enrichment_identity_fields.sql
    to already be applied; enabling the flag before that migration is
    applied will fail loudly (unknown column) on the next _person_enrichment
    run, not silently -- same convention the split feature itself follows.
    """
    enabled = (os.environ.get("ETL3_NAME_IDENTITY_FIELDS_ENABLED") or "0").strip() == "1"
    return {"enabled": enabled}


def _v2_person_payload(v2_payloads, record_id, full_name, alias, relative_name,
                       nationality, present_address_text, permanent_address_text):
    payload = dict(v2_payloads.get(record_id) or {})
    if not payload.get("full_name"):
        payload["full_name"] = full_name
    if not payload.get("alias"):
        payload["alias"] = alias
    if not payload.get("relative_name"):
        payload["relative_name"] = relative_name
    if not payload.get("nationality"):
        payload["nationality"] = nationality
    if not payload.get("present_address_text") and present_address_text:
        payload["present_address_text"] = present_address_text
    if not payload.get("permanent_address_text") and permanent_address_text:
        payload["permanent_address_text"] = permanent_address_text
    return payload


def build_person_row_safe(source_system, person_id, record_id, payload, geo_kb=None,
                          persist_identity_metadata=False):
    """person_row(), isolated: returns (row_or_None, failure_or_None), never
    raises. One bad record must never abort the whole batch (per the ETL3
    regular-pipeline error-handling requirement) -- the caller gets back
    either a complete row or a small, loggable failure dict naming exactly
    which record failed and why; every OTHER record is unaffected either
    way. Nothing is ever partially written for the failed record: a
    raised exception here means no row is returned for it at all, so
    `rows` for the batch simply has no entry for that person_id.

    Pulled out of _person_enrichment's loop as its own pure function
    specifically so this isolation behaviour is unit-testable without a
    database connection (etl3/tests/test_enrichment.py exercises it
    directly with a payload engineered to make person_row raise).
    """
    try:
        row = person_row(
            source_system, person_id, payload, geo_kb=geo_kb,
            persist_identity_metadata=persist_identity_metadata,
        )
        return row, None
    except Exception as exc:
        return None, {
            "person_id": person_id, "source_system": source_system,
            "source_record_id": record_id, "error": f"{type(exc).__name__}: {exc}",
        }


def _person_enrichment(conn, run_id, geo_kb=None):
    people = _pairs(
        conn,
        """
        SELECT person_id, source_system, source_record_id,
               full_name, alias, relative_name, nationality,
               present_address_text, permanent_address_text
        FROM persons_unified
        """,
    )
    v2_payloads = {
        record_id: payload
        for record_id, payload in _latest(conn, "persons_source", "V2")
    }
    persist_identity_metadata = _name_identity_settings()["enabled"]
    rows = []
    failures = []
    for (
        person_id, source_system, record_id, full_name, alias, relative_name,
        nationality, present_address_text, permanent_address_text,
    ) in people:
        if source_system == "V2":
            payload = _v2_person_payload(
                v2_payloads, record_id, full_name, alias, relative_name,
                nationality, present_address_text, permanent_address_text,
            )
        else:
            # V1 has no persons_source; domicile/address come from unified text.
            payload = {
                "full_name": full_name,
                "alias": alias,
                "relative_name": relative_name,
                "nationality": nationality,
                "present_address_text": present_address_text,
                "permanent_address_text": permanent_address_text,
            }
        row, failure = build_person_row_safe(
            source_system, person_id, record_id, payload, geo_kb=geo_kb,
            persist_identity_metadata=persist_identity_metadata,
        )
        if row:
            rows.append(row)
        if failure:
            failures.append(failure)
    if failures:
        print(
            f"[person_enrichment] {len(failures)} record(s) failed and were "
            f"skipped (every other record still processed normally): "
            f"{failures[:5]}{' ...' if len(failures) > 5 else ''}",
        )
    stats = upsert_rows(
        conn, "person_enrichment", "person_id", rows,
        ["person_id", "source_system", "domicile_classification", "domicile_method",
         "nationality", "surname", "relation_type", "gender_source", "address_resolution",
         "raw_full_name", "cleaned_full_name", "cleaned_given_name",
         "cleaned_alias", "cleaned_relative_name", "input_hash"]
        + (["name_identified", "unidentified_reason", "extracted_role_hint",
            "extracted_nationality_hint", "review_flags"] if persist_identity_metadata else []),
        run_id, "person_enrichment",
    )
    stats["failed"] = len(failures)
    stats["failed_records"] = failures[:20]
    return stats


def _accused_status_index(conn):
    index = {}
    for record_id, payload in _latest(conn, "accused_source", "V2"):
        crime_id = payload.get("crime_id")
        seq = payload.get("seq_num")
        if crime_id is not None and seq is not None:
            index[(str(crime_id), str(seq))] = payload.get("accused_status")
    return index


def _arrest_enrichment(conn, run_id):
    unified = {
        (source_system, source_record_id): arrest_id
        for arrest_id, source_system, source_record_id in _pairs(
            conn, "SELECT arrest_id, source_system, source_record_id FROM arrests_unified"
        )
    }
    status_index = _accused_status_index(conn)
    rows = []
    for record_id, payload in _latest(conn, "arrests_source", "V2"):
        arrest_id = unified.get(("V2", record_id))
        if not arrest_id:
            continue
        status = status_index.get((str(payload.get("crime_id")), str(payload.get("accused_seq_no"))))
        row = arrest_row("V2", arrest_id, payload, accused_status=status)
        if row:
            rows.append(row)
    for record_id, payload in _latest(conn, "arrests_source", "V1"):
        arrest_id = unified.get(("V1", record_id))
        if not arrest_id:
            continue
        row = arrest_row("V1", arrest_id, payload, accused_status=payload.get("fir_status"))
        if row:
            rows.append(row)
    return upsert_rows(
        conn, "arrest_enrichment", "arrest_id", rows,
        ["arrest_id", "source_system", "is_41a_crpc", "is_41a_explain_submitted",
         "date_of_issue_41a", "accused_type", "arrest_flag_method", "input_hash"],
        run_id, "arrest_enrichment",
    )


def _person_payloads(conn):
    """Person identity keyed by (source_system, person_id).

    V2 uses persons_source. V1 has no separate persons API table; identity is
    on the accused dossier / accused_details and already on persons_unified.
    """
    out = {}
    for source_system in ("V1", "V2"):
        for record_id, payload in _latest(conn, "persons_source", source_system):
            person_id = payload.get("person_id") or record_id
            if person_id:
                out[(source_system, person_id)] = payload

    # V1 persons_source is empty; load persons_unified for linked identity.
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT person_id, full_name, alias, age, gender, occupation,
                   phone_number, present_address_text, permanent_address_text
            FROM persons_unified
            WHERE source_system = 'V1'
            """
        )
        for row in cur.fetchall():
            person_id = row[0]
            if not person_id or ("V1", person_id) in out:
                continue
            out[("V1", person_id)] = {
                "person_id": person_id,
                "full_name": row[1],
                "alias": row[2],
                "age": row[3],
                "gender": row[4],
                "occupation": row[5],
                "phone_number": row[6],
                "present_address_text": row[7],
                "permanent_address_text": row[8],
            }
    return out


def _compose_existing_accused_record(source_system, accused_id, payload, unified_meta, person_payload):
    """One CCTNS accused row for brief-facts enrichment. accused_id is required."""
    person = person_payload or {}
    v1 = map_v1_dossier_identity(payload) if source_system == "V1" else {}
    address = normalize_address_segments(
        _compose_address(person)
        or _text_or_none(person.get("present_address_text"))
        or v1.get("address")
    )
    return {
        "accused_id": accused_id,
        "source_system": source_system,
        "accused_code": payload.get("accused_code") or unified_meta.get("accused_code"),
        "person_id": unified_meta.get("person_id") or payload.get("person_id"),
        "type": payload.get("type") or payload.get("accused_type"),
        "accused_status": (
            unified_meta.get("accused_status")
            or payload.get("accused_status")
            or payload.get("status")
            or v1.get("accused_status")
        ),
        "is_ccl": (
            unified_meta.get("is_ccl")
            if unified_meta.get("is_ccl") is not None
            else payload.get("is_ccl")
        ),
        "full_name": (
            person.get("full_name") or v1.get("full_name")
            or payload.get("full_name") or payload.get("name")
        ),
        "alias_name": (
            person.get("alias") or person.get("alias_name")
            or v1.get("alias_name") or payload.get("alias")
        ),
        "age": (
            person.get("age") if person.get("age") is not None
            else v1.get("age") if v1.get("age") is not None
            else payload.get("age")
        ),
        "gender": person.get("gender") or v1.get("gender") or payload.get("gender"),
        "occupation": (
            person.get("occupation") or v1.get("occupation") or payload.get("occupation")
        ),
        "phone_numbers": (
            person.get("phone_number") or person.get("phone_numbers")
            or v1.get("phone_numbers") or payload.get("phone_number")
        ),
        "address": address,
        "status": (
            unified_meta.get("accused_status")
            or payload.get("accused_status")
            or payload.get("status")
            or v1.get("accused_status")
        ),
        "crime_id": unified_meta.get("crime_id"),
        "person_payload": person,
        "payload": payload,
    }


def _text_or_none(value):
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _load_stored_accused_extractions(conn, accused_ids):
    """Rebuild FIR extraction dicts from stored enrichment so a settled replay keeps them."""
    if not accused_ids:
        return []
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT accused_id, accused_code, role_in_crime, key_details, age, alias_name,
                   gender, occupation, address, phone_numbers, status, is_ccl, field_sources
            FROM accused_enrichment
            WHERE accused_id = ANY(%s)
            """,
            (list(accused_ids),),
        )
        stored = cur.fetchall()
    rebuilt = []
    for row in stored:
        (
            accused_id, accused_code, role_in_crime, key_details, age, alias_name,
            gender, occupation, address, phone_numbers, status, is_ccl, field_sources,
        ) = row
        sources = field_sources or {}
        if isinstance(sources, str):
            sources = json.loads(sources)
        item = {"accused_id": accused_id, "accused_code": accused_code, "explicit_ccl": None}
        for field, value in (
            ("role_in_crime", role_in_crime),
            ("key_details", key_details),
            ("age", age),
            ("alias_name", alias_name),
            ("gender", gender),
            ("occupation", occupation),
            ("address", address),
            ("phone_numbers", phone_numbers),
            ("status", status),
        ):
            if sources.get(field) == "LLM_FALLBACK" and value is not None:
                item[field] = value
        if sources.get("is_ccl") == "explicit_ccl" and is_ccl is True:
            item["explicit_ccl"] = True
        if any(k in item for k in (
            "role_in_crime", "key_details", "age", "alias_name", "gender",
            "occupation", "address", "phone_numbers", "status",
        )) or item["explicit_ccl"] is not None:
            rebuilt.append(item)
    return rebuilt


def _accused_enrichment(conn, run_id, accused_client=None, settings=None):
    """Enrich only existing CCTNS accused_id rows.

    Brief-facts AI fills missing fields when enabled. It never creates accused
    from narrative names and never invents a synthetic accused_id.
    """
    settings = settings or ai_settings()
    by_crime = _load_accused_by_crime(conn)
    facts = _brief_facts(conn)
    ai_on = accused_client is not None or settings.get("enabled")
    if ai_on and accused_client is None:
        accused_client = OllamaAccusedClient(
            settings["host"], settings["model"], settings["timeout"],
        )

    rows = []
    ai_stats = _empty_accused_ai_stats(settings.get("mode") or "backfill")
    ai_limit = settings.get("limit") or 0
    batch_size = settings.get("batch_size") or 5
    accused_latencies: list[float] = []
    for crime_id, records in by_crime.items():
        fact_entry = facts.get(crime_id)
        fir_text = fact_entry[1] if fact_entry else None

        if ai_on and fact_entry and accused_client is not None:
            ai_stats["eligible"] += 1
            _source_system, text = fact_entry
            peek = list(records)
            if peek and peek[0].get("source_system") == "V1":
                peek = apply_v1_code_type_and_ccl_numbering(peek, fir_text)
            roster = build_roster_for_prompt(peek)
            digest = _accused_input_digest(text, roster)
            if _ai_already_settled(conn, crime_id, digest):
                ai_stats["skipped"] += 1
                result = process_accused_ai_for_crime(
                    conn, crime_id, records, fact_entry,
                    accused_client, settings, accused_latencies,
                )
                rows.extend(result["rows"])
                continue
            if ai_limit and ai_stats["processed"] >= ai_limit:
                ai_stats["limit_reached"] += 1
                ai_stats["pending"] += 1
                # Still project rule-based enrichment without a new model call.
                result = process_accused_ai_for_crime(
                    conn, crime_id, records, None, None, settings, accused_latencies,
                )
                rows.extend(result["rows"])
                continue
            result = process_accused_ai_for_crime(
                conn, crime_id, records, fact_entry,
                accused_client, settings, accused_latencies,
            )
            outcome = result["outcome"]
            if outcome == "paused_ollama":
                conn.commit()
                ai_stats["pending"] += 1
                rows.extend(result["rows"])
                break
            if outcome != "skipped":
                ai_stats["processed"] += 1
            if outcome == "success":
                ai_stats["success"] += 1
            elif outcome == "empty":
                ai_stats["empty"] += 1
            elif outcome == "failed":
                ai_stats["failed"] += 1
            elif outcome == "skipped":
                ai_stats["skipped"] += 1
            rows.extend(result["rows"])
            if ai_stats["processed"] and ai_stats["processed"] % batch_size == 0:
                conn.commit()
                print(
                    f"[ai-accused] processed={ai_stats['processed']} "
                    f"success={ai_stats['success']} empty={ai_stats['empty']} "
                    f"failed={ai_stats['failed']} "
                    f"{_latency_summary(accused_latencies[-batch_size:])}",
                    flush=True,
                )
        else:
            result = process_accused_ai_for_crime(
                conn, crime_id, records, fact_entry if ai_on else None,
                accused_client if ai_on else None, settings, accused_latencies,
            )
            rows.extend(result["rows"])

    for crime_id in facts:
        if crime_id not in by_crime:
            ai_stats["no_accused"] += 1

    stats = upsert_rows(
        conn, "accused_enrichment", "accused_id", rows, ACCUSED_COLUMNS,
        run_id, "accused_enrichment",
    )
    stats["ai"] = ai_stats
    return stats


def _multi_accused_settings():
    enabled = (os.environ.get("ETL3_MULTI_ACCUSED_SPLIT_ENABLED") or "0").strip() == "1"
    return {"enabled": enabled}


def _load_parent_accused_for_split(conn):
    """One parent dict per existing accused_unified row whose linked
    person has a name -- the field that may carry a packed CCTNS name.
    Reuses _person_payloads so V1 (no persons_source) and V2 are both
    covered the same way _load_accused_by_crime already covers them.
    Never considers a row that is itself already a split child
    (derived_from_accused_id set) -- a split is not re-split.
    """
    persons = _person_payloads(conn)
    rows = []
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT accused_id, source_system, crime_id, person_id,
                   current_source_run_id, current_as_of
            FROM accused_unified
            WHERE derived_from_accused_id IS NULL
            """,
        )
        for (
            accused_id, source_system, crime_id, person_id,
            current_source_run_id, current_as_of,
        ) in cur.fetchall():
            person = persons.get((source_system, person_id)) if person_id else None
            full_name = (person or {}).get("full_name")
            if not full_name:
                continue
            rows.append({
                "accused_id": accused_id,
                "source_system": source_system,
                "crime_id": crime_id,
                "person_id": person_id,
                "current_source_run_id": current_source_run_id,
                "current_as_of": current_as_of,
                "full_name": full_name,
            })
    return rows


def _load_existing_crime_rosters(conn):
    """{crime_id: [(accused_id, full_name), ...]} for every non-split,
    non-superseded accused currently on that crime -- the comparison set
    etl3.merger.accused_overlap.find_crime_overlaps uses so a packed
    segment that already matches an existing, independently-coded accused
    on the SAME crime (the FIR 869/2026 pattern) is withheld rather than
    split into a third representation. An accused with no linkable/usable
    name is simply not useful as a comparison target and is skipped --
    name_overlap_score would never match it anyway.
    """
    persons = _person_payloads(conn)
    rosters = {}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT accused_id, source_system, crime_id, person_id
            FROM accused_unified
            WHERE derived_from_accused_id IS NULL AND split_superseded_at IS NULL
            """,
        )
        for accused_id, source_system, crime_id, person_id in cur.fetchall():
            person = persons.get((source_system, person_id)) if person_id else None
            full_name = (person or {}).get("full_name")
            if not full_name:
                continue
            rosters.setdefault(crime_id, []).append((accused_id, full_name))
    return rosters


def _load_parents_with_active_children(conn):
    """Set of parent accused_ids that currently have at least one active
    (non-superseded) split child. Used only so the shrink-to-single-name
    reconciliation path (see _multi_accused_split) can skip the
    per-parent existing_active_children lookup for the overwhelming
    majority of parents that never had any children to begin with --
    one cheap batched query instead of one query per parent candidate.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT derived_from_accused_id FROM accused_unified
            WHERE derived_from_accused_id IS NOT NULL AND split_superseded_at IS NULL
            """,
        )
        return {row[0] for row in cur.fetchall()}


def _multi_accused_split(conn, run_id):
    """Additive, feature-flagged stage: split a high-confidence packed
    accused name into REAL additional persons_unified / accused_unified
    rows, via etl3.merger.accused_split (merger-layer, since that module
    owns writes to *_unified; enrichment never has).

    Disabled by default (ETL3_MULTI_ACCUSED_SPLIT_ENABLED != '1') -- a
    no-op that runs no query and touches nothing, so existing behaviour is
    unchanged when the flag is off. Requires migration 018 (the new
    nullable *_unified columns + accused_split_audit table) to already be
    applied -- not executed anywhere by this repository yet; enabling the
    flag before that migration is applied will fail loudly (unknown
    column), not silently.

    Never invents a person from "and N others" or from a low-confidence/
    ambiguous pack (detect_multi_accused never returns segments for those).
    A parent that successfully splits is marked split_superseded_at (not
    deleted) so the existing AI roster builder (_load_accused_by_crime)
    stops asking the model to enrich the combined pack text once its
    children exist; a previously-created child no longer reproduced this
    run is retired the same way, never deleted.

    Once written, a child's name cleanup, address resolution, category/
    type classification, and AI brief-facts enrichment all happen via the
    EXISTING, unmodified _person_enrichment / _accused_enrichment / AI
    roster pipeline on this or a later run -- nothing here duplicates that.

    Crime-level duplicate guard: before a segment becomes a real child, it
    is checked (via build_split_rows' existing_crime_accused parameter,
    sourced from _load_existing_crime_rosters) against every OTHER
    non-split, non-superseded accused already on the SAME crime_id. An
    overlapping segment is withheld -- never split, never auto-linked --
    and logged instead (see etl3.merger.accused_split._log_overlap_withheld).
    There is no persisted review queue for this: it is re-evaluated fresh
    on every run, so a later run that no longer reproduces a given overlap
    (the conflicting record was itself retired, or the text changed enough
    to clear it) simply splits the segment normally -- no manual unblock
    step exists or is needed.

    Parent visibility is intentionally asymmetric and this is NOT a bug
    (see DOPAMS_ETL3_ACCUSED_RECONCILIATION_IMPLEMENTATION_REPORT.md
    section 4.1.1): a parent is marked split_superseded_at ONLY the first
    time it actually produces at least one real child (accused_rows
    non-empty) -- never merely because every one of its segments was
    withheld as an overlap. A fully-withheld (complete-overlap) parent's
    own accused_unified row is deliberately left visible, exactly as
    CCTNS V2 itself reported it; superseding it on an unconfirmed overlap
    would be an implicit identity decision this code is never allowed to
    make on its own.

    Single-name reconciliation: if a pack's source text stops parsing as
    a multi-accused pack at all (confidence "none", zero segments -- e.g.
    a 2-segment pack shrinks to one remaining name; detect_multi_accused's
    2+-marker minimum is never weakened to detect this), any real split
    children it previously produced are retired (never deleted) and the
    parent itself -- now the correct, sole live representation again -- is
    un-superseded so it becomes visible again, via
    _load_parents_with_active_children/unsupersede_parent_if_set.
    """
    settings = _multi_accused_settings()
    if not settings["enabled"]:
        return {"status": "disabled"}

    candidates = 0
    high_confidence = 0
    low_confidence = 0
    parents_split = 0
    parents_fully_held_as_overlap = 0
    parents_unsplit = 0
    parents_reconciled_to_single_name = 0
    children_superseded = 0
    segments_withheld_as_overlap = 0
    person_rows_all = []
    accused_rows_all = []
    audit_rows_all = []

    existing_crime_rosters = _load_existing_crime_rosters(conn)
    parents_with_active_children = _load_parents_with_active_children(conn)

    for parent in _load_parent_accused_for_split(conn):
        candidates += 1
        crime_roster = [
            (acc_id, name)
            for acc_id, name in existing_crime_rosters.get(parent["crime_id"], [])
            if acc_id != parent["accused_id"]
        ]
        person_rows, accused_rows, audit_rows, parse_result = build_split_rows(
            parent, parent["full_name"], existing_crime_accused=crime_roster,
        )

        if parse_result["confidence"] == "low":
            low_confidence += 1
            continue
        if not parse_result["segments"]:
            if parent["accused_id"] in parents_with_active_children:
                # The source no longer parses as a pack at all (see the
                # single-name-reconciliation docstring above), but real
                # children from an earlier run still exist -- retire them
                # (never delete) via the same diff/supersede path every
                # other reconciliation case uses, and make the parent
                # visible again since it is now the correct sole
                # representation.
                existing_ids = existing_active_children(conn, parent["accused_id"])
                children_superseded += supersede_children(conn, existing_ids)
                if unsupersede_parent_if_set(conn, parent["accused_id"]):
                    parents_unsplit += 1
                parents_reconciled_to_single_name += 1
            continue

        # Segments withheld as a crime-level overlap are simply absent
        # from accused_rows (see build_split_rows) -- the difference
        # against the segments the parser found is exactly how many were
        # withheld this run, for visibility in the stats below.
        withheld_this_parent = len(parse_result["segments"]) - len(accused_rows)
        segments_withheld_as_overlap += withheld_this_parent

        # Runs even when accused_rows ends up empty this time (every
        # segment withheld as an overlap) -- a previously-created real
        # child whose segment now overlaps a newly-relevant existing
        # accused must still be retired, never left as a stale duplicate.
        new_child_ids = [row["accused_id"] for row in accused_rows]
        existing_ids = existing_active_children(conn, parent["accused_id"])
        to_supersede = diff_superseded_children(existing_ids, new_child_ids)
        children_superseded += supersede_children(conn, to_supersede)

        if accused_rows:
            high_confidence += 1
            if supersede_parent_if_unset(conn, parent["accused_id"]):
                parents_split += 1
            person_rows_all.extend(person_rows)
            accused_rows_all.extend(accused_rows)
            audit_rows_all.extend(audit_rows)
        elif withheld_this_parent:
            parents_fully_held_as_overlap += 1

    write_stats = write_split_rows(
        conn, person_rows_all, accused_rows_all, audit_rows_all,
        enrichment_run_id=run_id,
    )
    return {
        "status": "ran",
        "accused_candidates": candidates,
        "high_confidence_packs": high_confidence,
        "low_confidence_packs": low_confidence,
        "parents_newly_split": parents_split,
        "parents_fully_held_as_overlap": parents_fully_held_as_overlap,
        "parents_unsplit": parents_unsplit,
        "parents_reconciled_to_single_name": parents_reconciled_to_single_name,
        "children_superseded": children_superseded,
        "segments_withheld_as_overlap": segments_withheld_as_overlap,
        "write_stats": write_stats,
    }


def _chargesheet_enrichment(conn, run_id):
    unified = {
        (source_system, source_module, source_record_id): charge_sheet_id
        for charge_sheet_id, source_system, source_module, source_record_id in _pairs(
            conn,
            """
            SELECT charge_sheet_id, source_system, source_module, source_record_id
            FROM chargesheets_unified
            """,
        )
    }
    rows = []
    specs = (
        ("V2", "chargesheets", "chargesheet_no"),
        ("V2", "charge_sheet_updates", "charge_sheet_no"),
        ("V1", "court", None),
    )
    for source_system, module, _ignored in specs:
        for record_id, payload in _latest(conn, "chargesheets_source", source_system, module):
            charge_sheet_id = unified.get((source_system, module, record_id))
            if not charge_sheet_id:
                continue
            nbw = payload.get("accused_requested_for_nbw")
            body = {
                "charge_sheet_id": charge_sheet_id,
                "source_system": source_system,
                "taken_on_file_date": payload.get("taken_on_file_date"),
                "taken_on_file_case_type": payload.get("taken_on_file_case_type"),
                "taken_on_file_court_case_no": payload.get("taken_on_file_court_case_no"),
                "accused_requested_for_nbw": as_json(nbw) if nbw is not None else None,
            }
            digest_body = dict(body)
            digest_body["accused_requested_for_nbw"] = nbw
            body["input_hash"] = _hash(digest_body)
            if all(body[k] is None for k in (
                "taken_on_file_date", "taken_on_file_case_type",
                "taken_on_file_court_case_no", "accused_requested_for_nbw",
            )):
                continue
            rows.append(body)
    return upsert_rows(
        conn, "chargesheet_enrichment", "charge_sheet_id", rows,
        ["charge_sheet_id", "source_system", "taken_on_file_date", "taken_on_file_case_type",
         "taken_on_file_court_case_no", "accused_requested_for_nbw", "input_hash"],
        run_id, "chargesheet_enrichment",
    )


def _hierarchy_enrichment(conn, run_id):
    known = {row[0] for row in _pairs(conn, "SELECT ps_code FROM hierarchy_unified")}
    rows = []
    for record_id, payload in _latest(conn, "hierarchy_source", "V2"):
        ps_code = payload.get("ps_code") or record_id
        if ps_code not in known:
            continue
        body = {
            "ps_code": ps_code,
            "sub_zone_code": payload.get("sub_zone_code"),
            "sub_zone_name": payload.get("sub_zone_name"),
            "adg_code": payload.get("adg_code"),
            "adg_name": payload.get("adg_name"),
        }
        if all(body[k] is None for k in ("sub_zone_code", "sub_zone_name", "adg_code", "adg_name")):
            continue
        body["input_hash"] = _hash(body)
        rows.append(body)
    return upsert_rows(
        conn, "hierarchy_enrichment", "ps_code", rows,
        ["ps_code", "sub_zone_code", "sub_zone_name", "adg_code", "adg_name", "input_hash"],
        run_id, "hierarchy_enrichment",
    )


def _property_enrichment(conn, run_id):
    known = {row[0] for row in _pairs(conn, "SELECT property_id FROM properties_unified")}
    rows = []
    for record_id, payload in _latest(conn, "properties_source", "V2"):
        if record_id not in known:
            continue
        body = {
            "property_id": record_id,
            "property_status": payload.get("property_status"),
            "nature": payload.get("nature"),
            "place_of_recovery": payload.get("place_of_recovery"),
            "category": payload.get("category"),
            "estimate_value": payload.get("estimate_value"),
            "recovered_value": payload.get("recovered_value"),
        }
        body["input_hash"] = _hash(body)
        rows.append(body)
    return upsert_rows(
        conn, "property_enrichment", "property_id", rows,
        ["property_id", "property_status", "nature", "place_of_recovery", "category",
         "estimate_value", "recovered_value", "input_hash"],
        run_id, "property_enrichment",
    )


def _fsl_enrichment(conn, run_id):
    rows = []
    for record_id, payload in _latest(conn, "fsl_source", "V2"):
        body = {
            "case_property_id": payload.get("case_property_id") or record_id,
            "crime_id": payload.get("crime_id"),
            "mo_id": payload.get("mo_id"),
            "status": payload.get("status"),
            "fsl_no": payload.get("fsl_no"),
            "opinion": payload.get("opinion"),
            "report_received": payload.get("report_received"),
            "date_disposal": payload.get("date_disposal"),
            "details_disposal": payload.get("details_disposal"),
            "place_disposal": payload.get("place_disposal"),
        }
        body["input_hash"] = _hash(body)
        rows.append(body)
    return upsert_rows(
        conn, "fsl_enrichment", "case_property_id", rows,
        ["case_property_id", "crime_id", "mo_id", "status", "fsl_no", "opinion",
         "report_received", "date_disposal", "details_disposal", "place_disposal", "input_hash"],
        run_id, "fsl_enrichment",
    )


def _disposal_enrichment(conn, run_id):
    known = {row[0] for row in _pairs(conn, "SELECT disposal_id FROM disposal_unified")}
    rows = []
    for record_id, payload in _latest(conn, "disposal_source", "V2"):
        disposal_id = str(payload.get("id") or record_id)
        if disposal_id not in known:
            continue
        body = {
            "disposal_id": disposal_id,
            "disposal_type": payload.get("disposal_type"),
            "disposal": payload.get("disposal"),
            "case_status": payload.get("case_status"),
            "disposed_at": payload.get("disposed_at"),
        }
        body["input_hash"] = _hash(body)
        rows.append(body)
    return upsert_rows(
        conn, "disposal_enrichment", "disposal_id", rows,
        ["disposal_id", "disposal_type", "disposal", "case_status", "disposed_at", "input_hash"],
        run_id, "disposal_enrichment",
    )


def _drug_enrichment(conn, run_id, kb_items, drug_kb_obj=None):
    known = {row[0] for row in _pairs(conn, "SELECT crime_id FROM crimes_unified")}
    v1 = _latest(conn, "accused_source", "V1")
    props = _latest(conn, "properties_source", "V2")
    built = drug_rows_from_sources(
        v1, props, kb_items, known, drug_kb_obj=drug_kb_obj,
    )
    v1_rows = [row for row in built if row["provenance"] == "v1_dossier"]
    v2_rows = [row for row in built if row["provenance"] == "v2_property"]
    return {
        "v1_dossier": replace_provenance(conn, "v1_dossier", v1_rows, DRUG_COLUMNS, run_id),
        "v2_property": replace_provenance(conn, "v2_property", v2_rows, DRUG_COLUMNS, run_id),
    }


def _brief_facts(conn):
    facts = {}
    for source_system, column in (("V2", "brief_facts"), ("V1", "fir_contents")):
        for record_id, payload in _latest(conn, "crimes_source", source_system):
            crime_id = payload.get("crime_id") if source_system == "V2" else payload.get("fir_reg_num")
            text = payload.get(column)
            if crime_id and text and len(str(text).strip()) > 20:
                facts[crime_id] = (source_system, str(text))
    return facts


def _ai_already_settled(conn, crime_id, digest):
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT status, attempt_count FROM ai_extraction_attempts
            WHERE crime_id = %s AND input_hash = %s
            """,
            (crime_id, digest),
        )
        rows = cur.fetchall()
    statuses = {status: count for status, count in rows}
    if "success" in statuses or "empty" in statuses or "invalid" in statuses:
        return True
    timeout_tries = statuses.get("timeout", 0) + statuses.get("error", 0)
    return timeout_tries >= 3


def _ollama_tags_healthy(host: str, timeout: float = 10.0) -> bool:
    if not host:
        return False
    try:
        with urllib.request.urlopen(host.rstrip("/") + "/api/tags", timeout=timeout) as resp:
            return 200 <= getattr(resp, "status", 200) < 300
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


def _wait_for_ollama(host: str, cooldown_sec: float, *, label: str = "ai") -> bool:
    """Pause until Ollama answers /api/tags. Returns False if still unhealthy after waits."""
    if _ollama_tags_healthy(host):
        return True
    # Bounded recovery attempts — never a tight restart loop.
    for attempt in range(1, 4):
        print(
            f"[{label}] ollama unhealthy; cooldown={cooldown_sec:.0f}s "
            f"attempt={attempt}/3",
            flush=True,
        )
        time.sleep(cooldown_sec)
        if _ollama_tags_healthy(host):
            print(f"[{label}] ollama healthy again; resuming", flush=True)
            return True
    print(f"[{label}] ollama still unhealthy after cooldowns; pausing input", flush=True)
    return False


def _pace_after_request(settings: dict, latencies: list) -> None:
    delay = float(settings.get("request_delay_sec") or 0)
    lat = last_inference_latency_sec()
    if lat is not None:
        latencies.append(float(lat))
    if delay > 0:
        time.sleep(delay)


def _latency_summary(latencies: list) -> str:
    if not latencies:
        return "latency_s=n/a"
    ordered = sorted(latencies)
    p95 = ordered[max(0, int(len(ordered) * 0.95) - 1)]
    avg = sum(ordered) / len(ordered)
    return f"latency_avg_s={avg:.1f} latency_p95_s={p95:.1f} latency_last_s={ordered[-1]:.1f}"


def _drug_input_digest(text: str) -> str:
    return _hash({"brief_facts": text})


def _accused_input_digest(text: str, roster) -> str:
    return _hash({"kind": "accused", "brief_facts": text, "roster": roster})


def _conn_usable(conn) -> bool:
    """True when the DB connection can still accept work after an error."""
    try:
        if getattr(conn, "closed", 0):
            return False
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
        return True
    except Exception:
        return False


def _load_accused_by_crime(conn) -> dict:
    """Map crime_id -> list of existing CCTNS accused records for AI enrichment.

    When ETL3_MULTI_ACCUSED_SPLIT_ENABLED=1 (and migration 018 applied),
    this also excludes a parent accused_unified row once it has been split
    (split_superseded_at set -- see _multi_accused_split) and includes each
    still-active split child (derived_from_accused_id set, split_superseded_at
    NULL), built from its own persons_unified row via _split_child_records,
    so the existing AI pipeline enriches it exactly like any other CCTNS
    accused. Both behaviours are complete no-ops, with no dependency on the
    new nullable columns, when the flag is off (the default).
    """
    split_enabled = _multi_accused_settings()["enabled"]
    unified = {}
    select_cols = (
        "accused_id, source_system, source_record_id, crime_id, person_id, "
        "accused_code, accused_status, is_ccl"
        + (", split_superseded_at" if split_enabled else "")
    )
    for row in _pairs(conn, f"SELECT {select_cols} FROM accused_unified"):
        if split_enabled:
            (
                accused_id, source_system, source_record_id, crime_id, person_id,
                accused_code, accused_status, is_ccl, split_superseded_at,
            ) = row
        else:
            (
                accused_id, source_system, source_record_id, crime_id, person_id,
                accused_code, accused_status, is_ccl,
            ) = row
            split_superseded_at = None
        unified[(source_system, source_record_id)] = {
            "accused_id": accused_id,
            "crime_id": crime_id,
            "person_id": person_id,
            "accused_code": accused_code,
            "accused_status": accused_status,
            "is_ccl": is_ccl,
            "split_superseded_at": split_superseded_at,
        }

    persons = _person_payloads(conn)
    by_crime = {}
    for source_system in ("V1", "V2"):
        for record_id, payload in _latest(conn, "accused_source", source_system):
            meta = unified.get((source_system, record_id))
            if not meta or not meta.get("accused_id"):
                continue
            if meta.get("split_superseded_at"):
                continue
            person_id = meta.get("person_id") or payload.get("person_id")
            person_payload = persons.get((source_system, person_id)) if person_id else None
            record = _compose_existing_accused_record(
                source_system, meta["accused_id"], payload, meta, person_payload,
            )
            crime_id = record.get("crime_id")
            if not crime_id:
                continue
            by_crime.setdefault(crime_id, []).append(record)

    if split_enabled:
        for record in _split_child_records(conn):
            by_crime.setdefault(record["crime_id"], []).append(record)
    return by_crime


def _split_child_records(conn):
    """Still-active split children (etl3/merger/accused_split.py), shaped
    like _compose_existing_accused_record's output, built from their own
    persons_unified row -- they have no accused_source/persons_source row
    of their own, since they were created by the splitter, not observed
    from a CCTNS API response.
    """
    rows = _pairs(
        conn,
        """
        SELECT a.accused_id, a.source_system, a.crime_id, a.person_id,
               p.full_name, p.alias, p.age, p.gender, p.occupation,
               p.phone_number, p.present_address_text, p.permanent_address_text
        FROM accused_unified a
        JOIN persons_unified p ON p.person_id = a.person_id
        WHERE a.derived_from_accused_id IS NOT NULL AND a.split_superseded_at IS NULL
        """,
    )
    records = []
    for (
        accused_id, source_system, crime_id, person_id, full_name, alias, age,
        gender, occupation, phone_number, present_address_text, permanent_address_text,
    ) in rows:
        records.append({
            "accused_id": accused_id,
            "source_system": source_system,
            "crime_id": crime_id,
            "person_id": person_id,
            "accused_code": None,
            "accused_status": None,
            "status": None,
            "is_ccl": None,
            "type": None,
            "full_name": full_name,
            "alias_name": alias,
            "age": age,
            "gender": gender,
            "occupation": occupation,
            "phone_numbers": phone_number,
            "address": normalize_address_segments(
                _text_or_none(present_address_text) or _text_or_none(permanent_address_text)
            ),
        })
    return records


def _empty_drug_stats(mode: str = "backfill") -> dict:
    return {
        "status": "ran",
        "mode": mode,
        "eligible": 0,
        "processed": 0,
        "success": 0,
        "empty": 0,
        "failed": 0,
        "skipped": 0,
        "pending": 0,
        "rejected": 0,
        "generic_rejected": 0,
        "unsupported": 0,
        "latency_samples": 0,
        "latency_avg_s": None,
    }


def _empty_accused_ai_stats(mode: str = "backfill") -> dict:
    return {
        "processed": 0,
        "success": 0,
        "empty": 0,
        "failed": 0,
        "skipped": 0,
        "no_accused": 0,
        "limit_reached": 0,
        "pending": 0,
        "eligible": 0,
        "mode": mode,
    }


def _bump(stats: dict, key: str, n: int = 1) -> None:
    stats[key] = stats.get(key, 0) + n


class CallBudget:
    """Atomic per-type cap on newly initiated model calls.

    ``limit <= 0`` means unlimited (production backfill). Reservations are
    taken before an Ollama request starts; release when a reserved slot was
    never used (settled skip / health pause). Failed reservations must not
    send a request.
    """

    def __init__(self, limit: int = 0):
        self._limit = max(0, int(limit or 0))
        self._lock = threading.Lock()
        self._used = 0

    @property
    def limit(self) -> int:
        return self._limit

    @property
    def used(self) -> int:
        with self._lock:
            return self._used

    def try_reserve(self) -> bool:
        """Reserve one call slot. True if unlimited or a free slot remained."""
        if not self._limit:
            return True
        with self._lock:
            if self._used >= self._limit:
                return False
            self._used += 1
            return True

    def release(self) -> None:
        """Return a reserved slot that never started a model request."""
        if not self._limit:
            return
        with self._lock:
            if self._used > 0:
                self._used -= 1


def _drug_finding_status_row(crime_id, source_system, status, method):
    body = {
        "crime_id": crime_id,
        "source_system": source_system,
        "status": status,
        "method": method,
    }
    body["input_hash"] = _hash(body)
    return body


def _finalize_drug_extraction(conn, run_id, crime_id, source_system, parsed, rows):
    """Shared outcome for every AI drug pass (per-FIR and bulk backfill alike).

    Centralizes the attempt status, the etl3_ai drug_extractions replace, and
    the crime-level drug_finding_status so no caller can persist drug rows
    while bypassing the crime-level classification, and "No drug Found" is
    only ever written here -- never as a fabricated drug_extractions row.

    Only two crime-level outcomes exist: "Drug found" (``rows`` non-empty --
    this already includes "Unidentified Substance" rows built by
    ``ai_drug_rows`` from physically-evidenced but unnamed ``ambiguous``
    items) and "No drug Found" (``rows`` empty, whether because nothing was
    proposed or everything proposed -- named or ambiguous -- was rejected
    for lacking physical seizure evidence). There is no "Manual review" or
    other intermediate status.
    """
    drugs = parsed.get("drugs") or []
    ambiguous = parsed.get("ambiguous") or []
    rejections = getattr(rows, "rejections", []) or []
    generic_rejected = unsupported = 0
    for rej in rejections:
        reason = rej.get("reason") or ""
        if reason == "GENERIC_IGNORED":
            generic_rejected += 1
        elif reason == "SOURCE_UNSUPPORTED":
            unsupported += 1

    if rows:
        validation_status = "partial" if rejections else "accepted"
        status, outcome = "success", "success"
        finding_status, finding_method = DRUG_FOUND, "ai_source_supported"
    elif drugs or ambiguous:
        validation_status = "rejected"
        status, outcome = "empty", "empty"
        finding_status, finding_method = NO_DRUG_FOUND, "all_proposed_items_rejected"
    else:
        validation_status = "empty"
        status, outcome = "empty", "empty"
        finding_status, finding_method = NO_DRUG_FOUND, "model_found_no_seizure"

    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM drug_extractions WHERE provenance = 'etl3_ai' AND crime_id = %s",
            (crime_id,),
        )
    if rows:
        upsert_rows(
            conn, "drug_extractions", "extraction_id", rows, DRUG_COLUMNS,
            run_id, "drug_extraction",
        )
    upsert_rows(
        conn, "drug_finding_status", "crime_id",
        [_drug_finding_status_row(crime_id, source_system, finding_status, finding_method)],
        DRUG_FINDING_COLUMNS, run_id, "drug_finding_status",
    )
    return {
        "status": status,
        "outcome": outcome,
        "validation_status": validation_status,
        "rejections": rejections,
        "generic_rejected": generic_rejected,
        "unsupported": unsupported,
        "ambiguous": ambiguous,
        "drug_finding_status": finding_status,
    }


def _run_with_db_heartbeat(conn, fn, *args, heartbeat_sec=30, **kwargs):
    """Run fn(*args, **kwargs) in a background thread while pinging conn.

    A single Ollama call can block the calling thread for minutes with zero
    DB traffic. Production has seen that connection die mid-call ("SSL
    connection has been closed unexpectedly") even though OS-level TCP
    keepalives stay active the whole time -- an earlier probe that survived
    15+ idle minutes was, in hindsight, also issuing a real query every 15s,
    so it never actually tested a connection with no application-level
    traffic at all. Real query traffic during the wait is cheap insurance
    against whatever in the path only treats that as "alive".
    """
    result_box: dict = {}

    def _target():
        try:
            result_box["value"] = fn(*args, **kwargs)
        except BaseException as exc:  # re-raised on the caller's thread below
            result_box["error"] = exc

    thread = threading.Thread(target=_target, daemon=True)
    thread.start()
    while thread.is_alive():
        thread.join(timeout=heartbeat_sec)
        if thread.is_alive():
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                conn.commit()
            except Exception:
                pass  # a truly dead conn surfaces to the caller as usual below
    if "error" in result_box:
        raise result_box["error"]
    return result_box["value"]


def process_drug_for_crime(
    conn,
    run_id,
    crime_id,
    source_system,
    text,
    client,
    kb_items,
    settings,
    latencies,
    *,
    drug_kb_obj=None,
):
    """One FIR drug AI pass. Caller owns settlement pre-check and commit.

    Returns outcome in
    {skipped, success, empty, failed, paused_ollama}.
    Preserves prompts, hashes, audit rows, and retry policy of run_ai_extraction.
    """
    digest = _drug_input_digest(text)
    if _ai_already_settled(conn, crime_id, digest):
        return {"outcome": "skipped", "digest": digest}
    cooldown = float(settings.get("health_cooldown_sec") or 60)
    if not _wait_for_ollama(settings["host"], cooldown, label="ai-drug"):
        return {"outcome": "paused_ollama", "digest": digest}
    source_module = "fir" if source_system == "V1" else "crimes"
    try:
        parsed, attempts, raw_response = _run_with_db_heartbeat(
            conn, extract_with_retry, client, text,
            max_retries=settings.get("max_retries", 1),
        )
    except AIExtractionError as exc:
        record_ai_attempt(
            conn, crime_id, digest, settings.get("model"), exc.status,
            getattr(exc, "attempts", 1), str(exc),
            source_system=source_system, source_module=source_module,
            raw_response=getattr(exc, "raw_response", None),
            validation_status="n/a",
        )
        _pace_after_request(settings, latencies)
        oom = "oom_non_retryable" in str(exc).lower()
        if oom:
            print(
                f"[ai-drug] GPU/OOM failure recorded for {crime_id}; "
                f"cooldown {cooldown:.0f}s",
                flush=True,
            )
            time.sleep(cooldown)
            if not _wait_for_ollama(settings["host"], cooldown, label="ai-drug"):
                return {"outcome": "failed", "digest": digest, "paused_after_oom": True}
        return {"outcome": "failed", "digest": digest, "paused_after_oom": False}

    drugs = parsed["drugs"]
    rows = ai_drug_rows(
        crime_id, source_system, drugs, kb_items,
        drug_kb_obj=drug_kb_obj, source_text=text,
        ambiguous_items=parsed.get("ambiguous"),
    )
    result = _finalize_drug_extraction(conn, run_id, crime_id, source_system, parsed, rows)
    record_ai_attempt(
        conn, crime_id, digest, settings.get("model"), result["status"], attempts, None,
        source_system=source_system, source_module=source_module,
        raw_response=raw_response, parsed_response=parsed,
        validation_status=result["validation_status"], validation_errors=result["rejections"] or None,
    )
    _pace_after_request(settings, latencies)
    return {
        "outcome": result["outcome"],
        "digest": digest,
        "rejected": len(result["rejections"]),
        "generic_rejected": result["generic_rejected"],
        "unsupported": result["unsupported"],
    }


def process_accused_ai_for_crime(
    conn,
    crime_id,
    records,
    fact_entry,
    accused_client,
    settings,
    latencies,
):
    """One FIR accused AI pass over the full roster. Caller commits.

    Multiple accused on one FIR share a single model call. Settlement uses the
    accused digest (kind + brief_facts + roster).
    """
    fir_text = fact_entry[1] if fact_entry else None
    work = list(records)
    if work and work[0].get("source_system") == "V1":
        work = apply_v1_code_type_and_ccl_numbering(work, fir_text)

    extractions = []
    outcome = "no_facts"
    if fact_entry and accused_client is not None:
        _source_system, text = fact_entry
        roster = build_roster_for_prompt(work)
        allowed_ids = [r["accused_id"] for r in work]
        allowed_codes = [r.get("accused_code") for r in work if r.get("accused_code")]
        digest = _accused_input_digest(text, roster)
        if _ai_already_settled(conn, crime_id, digest):
            outcome = "skipped"
            extractions = _load_stored_accused_extractions(conn, allowed_ids)
        else:
            cooldown = float(settings.get("health_cooldown_sec") or 60)
            if not _wait_for_ollama(settings["host"], cooldown, label="ai-accused"):
                return {
                    "outcome": "paused_ollama",
                    "digest": digest,
                    "rows": [],
                    "records": work,
                }
            try:
                parsed, attempts, raw_response = _run_with_db_heartbeat(
                    conn, extract_accused_with_retry,
                    accused_client, text, roster, allowed_ids, allowed_codes,
                    max_retries=settings.get("max_retries", 1),
                )
            except AIExtractionError as exc:
                record_ai_attempt(
                    conn, crime_id, digest, settings.get("model"),
                    exc.status, getattr(exc, "attempts", 1), str(exc),
                    source_system=_source_system,
                    source_module="fir" if _source_system == "V1" else "crimes",
                    raw_response=getattr(exc, "raw_response", None),
                    validation_status="n/a",
                )
                outcome = "failed"
                extractions = _load_stored_accused_extractions(conn, allowed_ids)
                _pace_after_request(settings, latencies)
            else:
                extractions = parsed.get("accused") or []
                status = "empty" if not extractions else "success"
                record_ai_attempt(
                    conn, crime_id, digest, settings.get("model"),
                    status, attempts, None,
                    source_system=_source_system,
                    source_module="fir" if _source_system == "V1" else "crimes",
                    raw_response=raw_response,
                    parsed_response=parsed,
                    validation_status="accepted" if extractions else "empty",
                )
                outcome = "success" if extractions else "empty"
                _pace_after_request(settings, latencies)
    else:
        # No fresh model call this pass (AI disabled, no FIR text, or
        # call-budget exhausted). Reload whatever was already stored so a
        # pass made with AI off never blanks a previously AI-derived
        # role_in_crime/accused_type back to null -- same reload already
        # used above for the "already settled" case, just not gated on it.
        allowed_ids = [r["accused_id"] for r in work]
        extractions = _load_stored_accused_extractions(conn, allowed_ids)
    merged = enrich_existing_accused(work, extractions, fir_text=fir_text)
    return {
        "outcome": outcome,
        "rows": merged["rows"],
        "records": work,
    }


def _apply_drug_outcome(drug_stats, result, latencies, batch_size):
    """Update drug counters from one process_drug_for_crime result. Returns flags."""
    outcome = result["outcome"]
    paused = False
    called = False
    if outcome == "skipped":
        drug_stats["skipped"] += 1
    elif outcome == "paused_ollama":
        drug_stats["pending"] += 1
        paused = True
    else:
        called = True
        drug_stats["processed"] += 1
        if outcome == "success":
            drug_stats["success"] += 1
        elif outcome == "empty":
            drug_stats["empty"] += 1
        elif outcome == "failed":
            drug_stats["failed"] += 1
        _bump(drug_stats, "rejected", result.get("rejected") or 0)
        _bump(drug_stats, "generic_rejected", result.get("generic_rejected") or 0)
        _bump(drug_stats, "unsupported", result.get("unsupported") or 0)
        if result.get("paused_after_oom"):
            paused = True
        if drug_stats["processed"] % batch_size == 0:
            print(
                f"[ai-per-fir] drug processed={drug_stats['processed']} "
                f"success={drug_stats['success']} empty={drug_stats['empty']} "
                f"failed={drug_stats['failed']} "
                f"{_latency_summary(latencies[-batch_size:])}",
                flush=True,
            )
    return {"paused": paused, "called": called, "outcome": outcome}


def _apply_accused_outcome(accused_stats, result, latencies, batch_size):
    outcome = result["outcome"]
    paused = False
    called = False
    if outcome == "paused_ollama":
        accused_stats["pending"] += 1
        paused = True
    else:
        if outcome != "skipped":
            called = True
            accused_stats["processed"] += 1
        if outcome == "success":
            accused_stats["success"] += 1
        elif outcome == "empty":
            accused_stats["empty"] += 1
        elif outcome == "failed":
            accused_stats["failed"] += 1
        elif outcome == "skipped":
            accused_stats["skipped"] += 1
        if called and accused_stats["processed"] % batch_size == 0:
            print(
                f"[ai-per-fir] accused processed={accused_stats['processed']} "
                f"success={accused_stats['success']} empty={accused_stats['empty']} "
                f"failed={accused_stats['failed']} "
                f"{_latency_summary(latencies[-batch_size:])}",
                flush=True,
            )
    return {"paused": paused, "called": called, "outcome": outcome, "rows": result.get("rows") or []}


def _process_one_crime_ai(
    conn,
    run_id,
    crime_id,
    *,
    fact_entry,
    records,
    known,
    do_drugs,
    do_accused,
    drug_client,
    accused_client,
    kb_items,
    drug_kb_obj,
    settings,
    drug_latencies,
    accused_latencies,
    drug_budget: CallBudget,
    accused_budget: CallBudget,
):
    """Drug then accused for one FIR. Caller owns stop flags; budgets gate calls."""
    batch_size = settings.get("batch_size") or 5
    drug_delta = _empty_drug_stats(settings.get("mode") or "backfill")
    accused_delta = _empty_accused_ai_stats(settings.get("mode") or "backfill")
    paused = False
    drug_called = False
    accused_called = False
    db_dead = False

    if do_drugs and crime_id in known and fact_entry is not None:
        drug_delta["eligible"] += 1
        source_system, text = fact_entry
        digest = _drug_input_digest(text)
        if _ai_already_settled(conn, crime_id, digest):
            drug_delta["skipped"] += 1
        elif not drug_budget.try_reserve():
            drug_delta["pending"] += 1
        else:
            reserved = True
            try:
                result = process_drug_for_crime(
                    conn, run_id, crime_id, source_system, text,
                    drug_client, kb_items, settings, drug_latencies,
                    drug_kb_obj=drug_kb_obj,
                )
                flags = _apply_drug_outcome(drug_delta, result, drug_latencies, batch_size)
                drug_called = flags["called"]
                # Release if reserved but no model request was started.
                if reserved and not drug_called:
                    drug_budget.release()
                    reserved = False
                if flags["outcome"] == "paused_ollama":
                    conn.commit()
                    paused = True
                    print(f"[ai-per-fir] drug paused (ollama) crime_id={crime_id}", flush=True)
                else:
                    if flags["called"] or flags["outcome"] == "skipped":
                        conn.commit()
                    paused = flags["paused"]
            except Exception as exc:
                # Keep reservation: call may have started or failed mid-flight.
                try:
                    conn.rollback()
                except Exception:
                    pass
                drug_delta["failed"] += 1
                # Count exception after reserve as an initiated attempt for cap.
                drug_called = True
                print(
                    f"[ai-per-fir] drug error crime_id={crime_id}: "
                    f"{type(exc).__name__}: {exc}",
                    flush=True,
                )
                if not _conn_usable(conn):
                    db_dead = True

    if not paused and not db_dead and do_accused and records:
        if fact_entry is not None and accused_client is not None:
            accused_delta["eligible"] += 1
            _source_system, text = fact_entry
            peek = list(records)
            if peek and peek[0].get("source_system") == "V1":
                peek = apply_v1_code_type_and_ccl_numbering(peek, text)
            roster = build_roster_for_prompt(peek)
            digest = _accused_input_digest(text, roster)
            if _ai_already_settled(conn, crime_id, digest):
                accused_delta["skipped"] += 1
            elif not accused_budget.try_reserve():
                accused_delta["limit_reached"] += 1
                accused_delta["pending"] += 1
            else:
                reserved = True
                try:
                    result = process_accused_ai_for_crime(
                        conn, crime_id, records, fact_entry,
                        accused_client, settings, accused_latencies,
                    )
                    flags = _apply_accused_outcome(
                        accused_delta, result, accused_latencies, batch_size,
                    )
                    accused_called = flags["called"]
                    if reserved and not accused_called:
                        accused_budget.release()
                        reserved = False
                    if flags["outcome"] == "paused_ollama":
                        conn.commit()
                        paused = True
                        print(
                            f"[ai-per-fir] accused paused (ollama) crime_id={crime_id}",
                            flush=True,
                        )
                    else:
                        if flags["rows"]:
                            upsert_rows(
                                conn, "accused_enrichment", "accused_id",
                                flags["rows"], ACCUSED_COLUMNS,
                                run_id, "accused_enrichment",
                            )
                        conn.commit()
                        paused = flags["paused"]
                except Exception as exc:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    accused_delta["failed"] += 1
                    accused_called = True
                    print(
                        f"[ai-per-fir] accused error crime_id={crime_id}: "
                        f"{type(exc).__name__}: {exc}",
                        flush=True,
                    )
                    if not _conn_usable(conn):
                        db_dead = True
        elif fact_entry is None:
            try:
                result = process_accused_ai_for_crime(
                    conn, crime_id, records, None, None, settings, accused_latencies,
                )
                if result["rows"]:
                    upsert_rows(
                        conn, "accused_enrichment", "accused_id",
                        result["rows"], ACCUSED_COLUMNS,
                        run_id, "accused_enrichment",
                    )
                conn.commit()
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                print(
                    f"[ai-per-fir] accused rule-only error crime_id={crime_id}: "
                    f"{type(exc).__name__}: {exc}",
                    flush=True,
                )
                if not _conn_usable(conn):
                    db_dead = True

    return {
        "crime_id": crime_id,
        "drug": drug_delta,
        "accused": accused_delta,
        "paused": paused,
        "db_dead": db_dead,
        "drug_called": drug_called,
        "accused_called": accused_called,
    }


def _merge_stat_block(dst: dict, src: dict) -> None:
    for key, value in src.items():
        if key in ("status", "mode", "latency_avg_s"):
            continue
        if isinstance(value, (int, float)):
            dst[key] = dst.get(key, 0) + value


def _crime_recency_map(conn, crime_ids):
    """{crime_id: current_as_of} for crimes_unified rows among crime_ids.

    A crime_id with no row in crimes_unified (accused-only work whose crime
    never consolidated) is simply absent from the returned dict -- callers
    treat a missing key as "oldest", never as an error.
    """
    if not crime_ids:
        return {}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT crime_id, current_as_of FROM crimes_unified WHERE crime_id = ANY(%s)",
            (list(crime_ids),),
        )
        return dict(cur.fetchall())


def run_per_fir_ai_backfill(
    conn,
    run_id,
    kb_items,
    *,
    drug_client=None,
    accused_client=None,
    settings=None,
    drug_kb_obj=None,
    do_drugs: bool = True,
    do_accused: bool = True,
    stop_check=None,
):
    """Per-FIR scheduler: drug then accused for each crime.

    ``ETL3_AI_PARALLEL`` controls how many FIRs may call Ollama at once (each
    worker uses its own DB connection). Settlement checks and commits stay
    per enrichment type. stop_check() -> True stops scheduling new FIRs.
    """
    settings = settings or ai_settings()
    mode = settings.get("mode") or "backfill"
    limit = settings.get("limit") or 0
    batch_size = settings.get("batch_size") or 5
    parallel = configure_ollama_parallel(settings.get("parallel") or 1)

    # worker_hosts: one Ollama endpoint per concurrent worker, for true
    # per-GPU parallelism (one full model copy per GPU, no cross-GPU
    # pipeline split). Falls back to [settings["host"]] when unset, which
    # reproduces the prior single-host behaviour exactly.
    worker_hosts = settings.get("worker_hosts") or ([settings["host"]] if settings.get("host") else [])
    n_hosts = max(1, len(worker_hosts))

    if drug_client is not None:
        drug_clients = [drug_client]
    elif do_drugs and settings.get("enabled"):
        drug_clients = [
            OllamaDrugClient(h, settings["model"], settings["timeout"])
            for h in worker_hosts
        ]
    else:
        drug_clients = [None]

    if accused_client is not None:
        accused_clients = [accused_client]
    elif do_accused and settings.get("enabled"):
        accused_clients = [
            OllamaAccusedClient(h, settings["model"], settings["timeout"])
            for h in worker_hosts
        ]
    else:
        accused_clients = [None]

    if do_drugs and drug_clients[0] is None and not settings.get("enabled"):
        return {
            "status": "disabled",
            "drugs": _empty_drug_stats(mode),
            "accused": _empty_accused_ai_stats(mode),
        }

    known = {row[0] for row in _pairs(conn, "SELECT crime_id FROM crimes_unified")}
    facts = _brief_facts(conn)
    by_crime = _load_accused_by_crime(conn) if do_accused else {}

    drug_stats = _empty_drug_stats(mode)
    accused_stats = _empty_accused_ai_stats(mode)
    drug_latencies: list[float] = []
    accused_latencies: list[float] = []
    stats_lock = threading.Lock()
    drug_budget = CallBudget(limit)
    accused_budget = CallBudget(limit)
    stopped = False
    paused = False
    completed = 0
    progress_every = 25

    crime_ids = []
    seen = set()
    for crime_id in facts:
        if crime_id in seen:
            continue
        need_drug = do_drugs and crime_id in known
        need_accused = do_accused and crime_id in by_crime
        if not need_drug and not need_accused:
            continue
        seen.add(crime_id)
        crime_ids.append(crime_id)

    # Newest-first scheduling: a single ordering by crimes_unified.current_as_of
    # (the timestamp of the source observation each unified row currently
    # reflects) naturally gives a just-consolidated crime priority over the
    # historical backlog, and gives the backlog itself a newest-to-oldest
    # order -- one sort satisfies both without a second queue or checkpoint
    # table. A crime_id with no resolvable timestamp (e.g. an accused-only
    # row whose crime never made it into crimes_unified) sorts last, never
    # raises, and is never dropped from crime_ids.
    from datetime import datetime as _datetime, timezone as _timezone

    recency = _crime_recency_map(conn, crime_ids)
    _oldest = _datetime.min.replace(tzinfo=_timezone.utc)
    crime_ids.sort(key=lambda cid: recency.get(cid) or _oldest, reverse=True)

    # Deterministic round-robin: crime i uses worker_hosts[i % n_hosts], so
    # each GPU-pinned endpoint gets a steady share of distinct FIRs instead
    # of all workers sharing one host.
    host_idx_by_crime = {cid: i % n_hosts for i, cid in enumerate(crime_ids)}

    for crime_id in facts:
        if do_accused and crime_id not in by_crime:
            accused_stats["no_accused"] += 1

    # All of this function's own reads on `conn` (known/facts/by_crime/recency,
    # above) are done. With parallel>1 `conn` is never touched again -- each
    # worker opens its own connection -- so left uncommitted it would sit
    # idle-in-transaction for the entire run (hours to days for a full
    # backfill), holding back autovacuum's cleanup horizon the whole time.
    # Nothing was written, so commit vs rollback is equivalent; commit matches
    # the convention used elsewhere in this module.
    conn.commit()

    print(
        f"[ai-per-fir] start mode={mode} crimes={len(crime_ids)} "
        f"do_drugs={do_drugs} do_accused={do_accused} parallel={parallel} "
        f"worker_hosts={worker_hosts} "
        f"limit={limit or 'unlimited'} "
        f"batch_size={batch_size} request_delay_sec={settings.get('request_delay_sec')} "
        f"timeout_s={settings.get('timeout')} max_retries={settings.get('max_retries')}",
        flush=True,
    )

    def _budgets_exhausted() -> bool:
        if not limit:
            return False
        return (
            (not do_drugs or drug_budget.used >= limit)
            and (not do_accused or accused_budget.used >= limit)
        )

    def _handle_result(result):
        nonlocal paused, completed
        with stats_lock:
            _merge_stat_block(drug_stats, result["drug"])
            _merge_stat_block(accused_stats, result["accused"])
            if result["paused"]:
                paused = True
            completed += 1
            # Per-crime enrichment has no other log output for the entire
            # (possibly multi-day) run -- without this, the log file goes
            # silent right after the startup banner even while work is
            # genuinely progressing, and a stalled run looks identical to a
            # healthy one from the log alone.
            if completed % progress_every == 0 or completed == len(crime_ids):
                print(
                    f"[ai-per-fir] progress: {completed}/{len(crime_ids)} crimes "
                    f"drug_calls={drug_budget.used} accused_calls={accused_budget.used}",
                    flush=True,
                )
        return result["db_dead"]

    if parallel <= 1:
        for crime_id in crime_ids:
            if stop_check and stop_check():
                stopped = True
                break
            if paused:
                break
            if _budgets_exhausted():
                break
            host_idx = host_idx_by_crime.get(crime_id, 0)
            result = _process_one_crime_ai(
                conn, run_id, crime_id,
                fact_entry=facts.get(crime_id),
                records=by_crime.get(crime_id) or [],
                known=known,
                do_drugs=do_drugs,
                do_accused=do_accused,
                drug_client=drug_clients[host_idx % len(drug_clients)],
                accused_client=accused_clients[host_idx % len(accused_clients)],
                kb_items=kb_items,
                drug_kb_obj=drug_kb_obj,
                settings=settings,
                drug_latencies=drug_latencies,
                accused_latencies=accused_latencies,
                drug_budget=drug_budget,
                accused_budget=accused_budget,
            )
            if _handle_result(result):
                # This crime's own connection died (most often: it sat idle
                # through a slow Ollama call -- see _run_with_db_heartbeat).
                # That's local to this one item, not evidence the database
                # is unreachable, so reconnect and keep scanning the rest of
                # the backlog rather than aborting the whole run over one
                # bad crime -- previously the production trap where the
                # scheduler's "newest-first" order kept putting the same
                # poison-pill crime first and the run died there every cycle.
                try:
                    conn.close()
                except Exception:
                    pass
                conn = connections.get_unified_connection()
                print(
                    f"[ai-per-fir] reconnected after crime_id={crime_id} "
                    "(prior connection unusable); continuing",
                    flush=True,
                )
    else:
        # Parallel FIR workers: each opens its own write connection.
        # Sliding window: at most ``parallel`` FIRs in flight; pause/stop
        # stops scheduling new work (in-flight FIRs finish).
        # Call caps are enforced by shared CallBudget.try_reserve (atomic).
        lat_lock = threading.Lock()
        halt = threading.Event()

        def _worker(crime_id):
            if halt.is_set() or (stop_check and stop_check()):
                return {"crime_id": crime_id, "skipped_stop": True}
            local_drug_lat: list[float] = []
            local_accused_lat: list[float] = []
            host_idx = host_idx_by_crime.get(crime_id, 0)
            worker_conn = connections.get_unified_connection()
            try:
                result = _process_one_crime_ai(
                    worker_conn, run_id, crime_id,
                    fact_entry=facts.get(crime_id),
                    records=by_crime.get(crime_id) or [],
                    known=known,
                    do_drugs=do_drugs,
                    do_accused=do_accused,
                    drug_client=drug_clients[host_idx % len(drug_clients)],
                    accused_client=accused_clients[host_idx % len(accused_clients)],
                    kb_items=kb_items,
                    drug_kb_obj=drug_kb_obj,
                    settings=settings,
                    drug_latencies=local_drug_lat,
                    accused_latencies=local_accused_lat,
                    drug_budget=drug_budget,
                    accused_budget=accused_budget,
                )
                with lat_lock:
                    drug_latencies.extend(local_drug_lat)
                    accused_latencies.extend(local_accused_lat)
                return result
            finally:
                worker_conn.close()

        with ThreadPoolExecutor(max_workers=parallel, thread_name_prefix="ai-fir") as pool:
            pending = set()
            crime_iter = iter(crime_ids)

            def _submit_next():
                if halt.is_set():
                    return False
                if stop_check and stop_check():
                    halt.set()
                    return False
                if _budgets_exhausted():
                    return False
                try:
                    cid = next(crime_iter)
                except StopIteration:
                    return False
                pending.add(pool.submit(_worker, cid))
                return True

            for _ in range(parallel):
                if not _submit_next():
                    break

            while pending:
                done = next(as_completed(pending))
                pending.remove(done)
                result = done.result()
                if result.get("skipped_stop"):
                    stopped = True
                    halt.set()
                    continue
                # db_dead is scoped to this one crime's own connection (each
                # worker opens/closes a fresh one per crime below), not
                # evidence the database is unreachable -- don't let one bad
                # item halt the whole run. Only a genuine Ollama-health pause
                # (result["paused"]) should stop scheduling new work.
                _handle_result(result)
                if paused:
                    halt.set()
                    continue
                _submit_next()

            if halt.is_set() and stop_check and stop_check():
                stopped = True

    drug_stats["latency_samples"] = len(drug_latencies)
    drug_stats["latency_avg_s"] = (
        (sum(drug_latencies) / len(drug_latencies)) if drug_latencies else None
    )
    drug_stats["model_calls"] = drug_budget.used
    accused_stats["model_calls"] = accused_budget.used
    return {
        "status": "paused" if paused else ("stopped" if stopped else "ran"),
        "drugs": drug_stats,
        "accused": accused_stats,
        "crimes_visited": len(crime_ids),
        "parallel": parallel,
        "drug_model_calls": drug_budget.used,
        "accused_model_calls": accused_budget.used,
        "limit": limit,
    }


def run_ai_extraction(conn, run_id, kb_items, client=None, settings=None, drug_kb_obj=None):
    """Optional AI pass. Disabled unless ETL3_AI_ENABLED=1 or a client is injected.

    A failed call records an attempt and does not delete existing deterministic
    drug rows (v1_dossier / v2_property). Only provenance='etl3_ai' rows for the
    crime are replaced after a successful model response.

    Modes (from resolve_ai_settings):
      - limited: ETL3_AI_LIMIT caps new model calls this invocation
      - backfill: no call cap; ETL3_AI_BATCH_SIZE commits progress periodically
    """
    settings = settings or ai_settings()
    if client is None and not settings["enabled"]:
        return {"status": "disabled"}
    if client is None:
        client = OllamaDrugClient(settings["host"], settings["model"], settings["timeout"])
    known = {row[0] for row in _pairs(conn, "SELECT crime_id FROM crimes_unified")}
    facts = _brief_facts(conn)
    limit = settings.get("limit") or 0
    batch_size = settings.get("batch_size") or 5
    mode = settings.get("mode") or "backfill"
    cooldown = float(settings.get("health_cooldown_sec") or 60)
    processed = success = empty = failed = skipped = 0
    rejected = generic_rejected = unsupported = 0
    pending = eligible = 0
    latencies: list[float] = []
    print(
        f"[ai-drug] start mode={mode} batch_size={batch_size} "
        f"request_delay_sec={settings.get('request_delay_sec')} "
        f"timeout_s={settings.get('timeout')} max_retries={settings.get('max_retries')}",
        flush=True,
    )
    for crime_id, (source_system, text) in facts.items():
        if crime_id not in known:
            continue
        eligible += 1
        digest = _hash({"brief_facts": text})
        if _ai_already_settled(conn, crime_id, digest):
            skipped += 1
            continue
        if limit and processed >= limit:
            pending += 1
            continue
        if not _wait_for_ollama(settings["host"], cooldown, label="ai-drug"):
            # Preserve resumability: commit what we have and stop new work.
            conn.commit()
            pending += 1
            print(
                f"[ai-drug] paused after unhealthy Ollama; "
                f"processed={processed} pending_remaining_estimate={eligible - skipped - processed}",
                flush=True,
            )
            break
        processed += 1
        source_module = "fir" if source_system == "V1" else "crimes"
        try:
            parsed, attempts, raw_response = extract_with_retry(
                client, text, max_retries=settings.get("max_retries", 1),
            )
        except AIExtractionError as exc:
            record_ai_attempt(
                conn, crime_id, digest, settings.get("model"), exc.status,
                getattr(exc, "attempts", 1), str(exc),
                source_system=source_system, source_module=source_module,
                validation_status="n/a",
            )
            failed += 1
            _pace_after_request(settings, latencies)
            if "oom_non_retryable" in str(exc).lower():
                conn.commit()
                print(
                    f"[ai-drug] GPU/OOM failure recorded; pausing for cooldown "
                    f"{cooldown:.0f}s before health re-check",
                    flush=True,
                )
                time.sleep(cooldown)
                if not _wait_for_ollama(settings["host"], cooldown, label="ai-drug"):
                    break
            if processed % batch_size == 0:
                conn.commit()
                print(
                    f"[ai-drug] mode={mode} processed={processed} success={success} "
                    f"empty={empty} failed={failed} skipped={skipped} pending={pending} "
                    f"{_latency_summary(latencies[-batch_size:])}",
                    flush=True,
                )
            continue
        drugs = parsed["drugs"]
        rows = ai_drug_rows(
            crime_id, source_system, drugs, kb_items,
            drug_kb_obj=drug_kb_obj, source_text=text,
            ambiguous_items=parsed.get("ambiguous"),
        )
        result = _finalize_drug_extraction(conn, run_id, crime_id, source_system, parsed, rows)
        rejected += len(result["rejections"])
        generic_rejected += result["generic_rejected"]
        unsupported += result["unsupported"]
        if result["outcome"] == "success":
            success += 1
        else:
            empty += 1
        record_ai_attempt(
            conn, crime_id, digest, settings.get("model"), result["status"], attempts, None,
            source_system=source_system, source_module=source_module,
            raw_response=raw_response, parsed_response=parsed,
            validation_status=result["validation_status"], validation_errors=result["rejections"] or None,
        )
        _pace_after_request(settings, latencies)
        if processed % batch_size == 0:
            conn.commit()
            print(
                f"[ai-drug] mode={mode} processed={processed} success={success} "
                f"empty={empty} failed={failed} skipped={skipped} pending={pending} "
                f"{_latency_summary(latencies[-batch_size:])}",
                flush=True,
            )
    return {
        "status": "ran",
        "mode": mode,
        "eligible": eligible,
        "processed": processed,
        "success": success,
        "empty": empty,
        "failed": failed,
        "skipped": skipped,
        "pending": pending,
        "rejected": rejected,
        "generic_rejected": generic_rejected,
        "unsupported": unsupported,
        "latency_samples": len(latencies),
        "latency_avg_s": (sum(latencies) / len(latencies)) if latencies else None,
    }


def run_enrichment(conn, run_id, ai_client=None, accused_client=None):
    """Full enrichment from current observations. Safe to call again.

    Each family is committed on its own so a crash mid-run can restart
    without duplicating change_log rows for families that already finished.
    ``ai_client`` is the optional drug extractor. ``accused_client`` is the
    optional known-accused brief-facts enricher. Neither invents accused rows.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO enrichment_run_log (run_id, status) VALUES (%s, 'running')
            ON CONFLICT (run_id) DO UPDATE SET status = 'running', finished_at = NULL
            """,
            (run_id,),
        )
    conn.commit()
    drug_kb_obj = drug_kb.load_drug_kb(conn)
    kb_items = drug_kb_obj.items
    geo_kb = load_geo_kb(conn, schema="kb")
    stats = {}
    try:
        steps = (
            ("crimes", lambda: _crime_enrichment(conn, run_id)),
            ("persons", lambda: _person_enrichment(conn, run_id, geo_kb)),
            ("arrests", lambda: _arrest_enrichment(conn, run_id)),
            ("accused", lambda: _accused_enrichment(
                conn, run_id, accused_client=accused_client,
            )),
            ("multi_accused_split", lambda: _multi_accused_split(conn, run_id)),
            ("chargesheets", lambda: _chargesheet_enrichment(conn, run_id)),
            ("hierarchy", lambda: _hierarchy_enrichment(conn, run_id)),
            ("properties", lambda: _property_enrichment(conn, run_id)),
            ("fsl", lambda: _fsl_enrichment(conn, run_id)),
            ("disposal", lambda: _disposal_enrichment(conn, run_id)),
            ("drugs", lambda: _drug_enrichment(
                conn, run_id, kb_items, drug_kb_obj=drug_kb_obj,
            )),
            ("ai", lambda: run_ai_extraction(
                conn, run_id, kb_items, client=ai_client, drug_kb_obj=drug_kb_obj,
            )),
        )
        for name, fn in steps:
            stats[name] = fn()
            conn.commit()
    except Exception as exc:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE enrichment_run_log
                SET finished_at = now(), status = 'failed', stats = %s
                WHERE run_id = %s
                """,
                (json.dumps({"error": str(exc), "completed": stats}), run_id),
            )
        conn.commit()
        raise
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE enrichment_run_log
            SET finished_at = now(), status = 'success', stats = %s
            WHERE run_id = %s
            """,
            (json.dumps(stats), run_id),
        )
    conn.commit()
    return stats
