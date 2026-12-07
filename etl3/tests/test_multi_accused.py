"""Unit tests for conservative multi-accused pack detection and the pure,
DB-agnostic half of the split-row builder. No database -- pure functions
only. The DB-touching half (etl3.merger.accused_split.write_split_rows /
supersede_children / existing_active_children) requires migration 018 to be
applied and is reviewed, not exercised, here.

Run directly: python etl3/tests/test_multi_accused.py
"""
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from etl3.enrichment.multi_accused import detect_multi_accused, trailer_address_text
from etl3.enrichment.names import clean_person_names
from etl3.merger.accused_split import (
    build_split_rows,
    diff_superseded_children,
    split_child_id,
)


def check(label, fn):
    try:
        fn()
        print(f"[PASS] {label}")
    except Exception as exc:
        print(f"[FAIL] {label}: {type(exc).__name__}: {exc}")
        raise


def _parent(accused_id="V1:FIR1:acc1", source_system="V1", crime_id="FIR1",
            person_id="V1:FIR1:acc1:person", run_id="run-1", as_of="2026-01-01T00:00:00Z"):
    return {
        "accused_id": accused_id,
        "source_system": source_system,
        "crime_id": crime_id,
        "person_id": person_id,
        "current_source_run_id": run_id,
        "current_as_of": as_of,
    }


# ---------------------------------------------------------------------------
# detect_multi_accused: high-confidence numbered packs
# ---------------------------------------------------------------------------

def test_two_numbered_names_high_confidence():
    r = detect_multi_accused("1) Abhishek Kumar, 2) Golla Srinivasulu")
    assert r["confidence"] == "high"
    assert r["method"] == "numbered_pack_v1"
    assert [s["raw_text"] for s in r["segments"]] == ["Abhishek Kumar", "Golla Srinivasulu"]
    assert [s["segment_index"] for s in r["segments"]] == [1, 2]
    assert [s["label_number"] for s in r["segments"]] == [1, 2]


def test_three_numbered_names_high_confidence():
    r = detect_multi_accused("1) Abhishek Kumar, 2) Golla Srinivasulu, 3) Mohammed Irfan")
    assert r["confidence"] == "high"
    assert len(r["segments"]) == 3
    assert r["segments"][2]["raw_text"] == "Mohammed Irfan"


def test_leading_zero_and_semicolon():
    r = detect_multi_accused("01) Ravi Kumar; 02) Mohan Rao")
    assert r["confidence"] == "high"
    assert [s["raw_text"] for s in r["segments"]] == ["Ravi Kumar", "Mohan Rao"]


def test_mixed_marker_punctuation_still_sequential():
    r = detect_multi_accused("1) Ravi Kumar, 2. Mohan Rao")
    assert r["confidence"] == "high"
    assert [s["raw_text"] for s in r["segments"]] == ["Ravi Kumar", "Mohan Rao"]


def test_numbered_names_with_initials_and_relationship_preserved():
    r = detect_multi_accused("1) A. Pawan Reddy, 2) K. Vamsi Krishna")
    assert r["confidence"] == "high"
    assert r["segments"][0]["raw_text"] == "A. Pawan Reddy"
    assert r["segments"][1]["raw_text"] == "K. Vamsi Krishna"

    r2 = detect_multi_accused("1) Kiran s/o Ram, 2) Suresh s/o Krishna")
    assert r2["confidence"] == "high"
    assert r2["segments"][0]["raw_text"] == "Kiran s/o Ram"
    assert r2["segments"][1]["raw_text"] == "Suresh s/o Krishna"


def test_shared_trailer_split_off_last_segment_only():
    r = detect_multi_accused(
        "1) Ramesh s/o Raju, 2) Suresh s/o Krishna, both R/o Hyderabad",
    )
    assert r["confidence"] == "high"
    assert r["shared_trailer_text"] == "both R/o Hyderabad"
    assert r["shared_address_text"] == "Hyderabad"
    assert r["segments"][0]["raw_text"] == "Ramesh s/o Raju"
    assert r["segments"][1]["raw_text"] == "Suresh s/o Krishna"


def test_trailer_address_text_helper():
    assert trailer_address_text("both R/o Hyderabad") == "Hyderabad"
    assert trailer_address_text("all R/o Secunderabad, Telangana") == "Secunderabad, Telangana"
    assert trailer_address_text(None) is None
    assert trailer_address_text("") is None


# ---------------------------------------------------------------------------
# detect_multi_accused: false-positive guards (must stay "none")
# ---------------------------------------------------------------------------

def test_single_leading_index_not_split():
    assert detect_multi_accused("1. Mohd Habeeb")["confidence"] == "none"


def test_initials_not_mistaken_for_markers():
    assert detect_multi_accused("A. Bhujangarao")["confidence"] == "none"
    assert detect_multi_accused("K. Vamsi Krishna")["confidence"] == "none"


def test_single_accused_code_reference_still_not_split():
    """Extended behaviour (DOPAMS_ETL3_NAME_CLEANING_EDGE_CASE_AUDIT.md /
    follow-up implementation task): accused-code markers are now split
    evidence under the SAME 2+-marker guard already proven safe for the
    plain N./N) style -- but a SINGLE accused-code reference to its own
    name (one marker, never two) still never qualifies, exactly as
    before. This is the one assertion from the pre-extension test that
    stays true unconditionally."""
    assert detect_multi_accused("A-1")["confidence"] == "none"
    assert detect_multi_accused("A-1: Cheekati Srinivas")["confidence"] == "none"
    assert detect_multi_accused("A5: Somnath")["confidence"] == "none"


def test_phone_and_house_number_digits_not_mistaken_for_markers():
    assert detect_multi_accused("Ravi Kumar, Mobile 9876543210")["confidence"] == "none"
    assert detect_multi_accused("H.No. 1-2-3, Hyderabad")["confidence"] == "none"


def test_empty_and_none_input():
    for value in (None, "", "   "):
        r = detect_multi_accused(value)
        assert r["confidence"] == "none"
        assert r["segments"] == []


# ---------------------------------------------------------------------------
# detect_multi_accused: accused-code (A-N) markers as split evidence
# (extended per DOPAMS_ETL3_NAME_CLEANING_EDGE_CASE_AUDIT.md finding B-5 /
# the follow-up implementation task's explicit requirement to support
# "A1. Person A, A2. Person B" and "A-1: Person A, A-2: Person B").
# ---------------------------------------------------------------------------

def test_a_code_markers_split_at_high_confidence_when_unambiguous():
    r = detect_multi_accused("A1) Ravi Kumar, A2) Suresh")
    assert r["confidence"] == "high"
    assert r["method"] == "a_code_pack_v1"
    assert [s["raw_text"] for s in r["segments"]] == ["Ravi Kumar", "Suresh"]
    assert [s["label_number"] for s in r["segments"]] == [1, 2]

    colon_form = detect_multi_accused("A-1: Person A, A-2: Person B")
    assert colon_form["confidence"] == "high"
    assert [s["raw_text"] for s in colon_form["segments"]] == ["Person A", "Person B"]

    three_way = detect_multi_accused("A1. Ravi Kumar, A2. Suresh Babu, A3. Mohan Rao")
    assert three_way["confidence"] == "high"
    assert len(three_way["segments"]) == 3
    assert three_way["segments"][2]["raw_text"] == "Mohan Rao"


def test_a_code_hyphen_marker_two_segments():
    """Task Test 4 -- hyphen terminator alone, two segments."""
    r = detect_multi_accused("A1-Gantala Konda, A2-Banavath Bichya")
    assert r["confidence"] == "high"
    assert r["method"] == "a_code_pack_v1"
    assert [s["raw_text"] for s in r["segments"]] == ["Gantala Konda", "Banavath Bichya"]
    assert [s["label_number"] for s in r["segments"]] == [1, 2]


def test_a_code_period_marker_two_segments():
    """Task Test 1 -- period format (pre-existing behaviour, reconfirmed)."""
    r = detect_multi_accused("A1. Gantala Konda, A2. Banavath Bichya")
    assert r["confidence"] == "high"
    assert [s["raw_text"] for s in r["segments"]] == ["Gantala Konda", "Banavath Bichya"]


def test_a_code_paren_marker_two_segments():
    """Task Test 2 -- closing-parenthesis format (pre-existing, reconfirmed)."""
    r = detect_multi_accused("A1) Gantala Konda, A2) Banavath Bichya")
    assert r["confidence"] == "high"
    assert [s["raw_text"] for s in r["segments"]] == ["Gantala Konda", "Banavath Bichya"]


def test_a_code_colon_marker_two_segments():
    """Task Test 3 -- colon format (pre-existing, reconfirmed)."""
    r = detect_multi_accused("A1: Gantala Konda, A2: Banavath Bichya")
    assert r["confidence"] == "high"
    assert [s["raw_text"] for s in r["segments"]] == ["Gantala Konda", "Banavath Bichya"]


def test_a_code_mixed_marker_formats_in_one_string():
    """Task Test 5 / acceptance criterion -- all four terminator styles
    (period, paren, colon, hyphen) mixed in a single raw string must each
    be recognized and split into exactly the four plain person names, with
    no accused-code/label text leaking into any extracted name."""
    r = detect_multi_accused(
        "A1. Gantala Konda, A2) Banavath Bichya, A3: Banavath Pandu, A4-Banavath Pandu",
    )
    assert r["confidence"] == "high"
    assert r["method"] == "a_code_pack_v1"
    assert [s["raw_text"] for s in r["segments"]] == [
        "Gantala Konda", "Banavath Bichya", "Banavath Pandu", "Banavath Pandu",
    ]
    assert [s["label_number"] for s in r["segments"]] == [1, 2, 3, 4]
    for segment in r["segments"]:
        text = segment["raw_text"]
        assert not re.search(r"\bA\d", text, re.IGNORECASE)
        assert "Accused" not in text
        assert re.match(r"^[A-Za-z][A-Za-z.\s]*$", text)


def test_legitimate_hyphenated_name_not_mistaken_for_a_code_marker():
    """Task Test 6 -- a hyphen that is part of an ordinary person's name
    (not preceded by "A<digit>") must never be read as an accused-code
    separator. The marker pattern requires a literal "A" immediately
    followed by digits, so an unrelated hyphenated name never matches."""
    assert detect_multi_accused("Mohammed-Ali Khan")["confidence"] == "none"
    assert detect_multi_accused("Siva-Rama Krishna, Veera-Bhadra Rao")["confidence"] == "none"
    # Two real people joined by a bare comma, neither name A-code-shaped --
    # falls through to the (never-auto-split) unnumbered-candidate path.
    r = detect_multi_accused("Siva-Rama Krishna, Veera-Bhadra Rao")
    assert r["segments"] == []


def test_single_hyphen_a_code_self_reference_still_not_split():
    """Task Test 7 -- a single accused whose own name happens to carry its
    own hyphenated code reference must not trigger a split (same 2+-marker
    guard already proven for the period/paren/colon styles)."""
    assert detect_multi_accused("A1-Gantala Konda")["confidence"] == "none"
    assert detect_multi_accused("A1-Gantala Konda")["segments"] == []


def test_a_code_hyphen_malformed_pack_follows_existing_review_behaviour():
    """Task Test 8 -- malformed/ambiguous hyphen-style packs are downgraded
    exactly like their period/paren/colon equivalents already are: never
    silently discarded, never auto-split, routed to the existing "low"
    confidence + candidate_segments review path."""
    # Non-sequential numbers (1, 3) -- same guard as the plain N. style.
    r = detect_multi_accused("A1-Gantala Konda, A3-Banavath Pandu")
    assert r["confidence"] == "low"
    assert r["segments"] == []
    assert "non_sequential_marker_numbers" in r["warnings"]

    # Missing leading marker (starts at A2, not A1) -- same guard.
    r2 = detect_multi_accused("Gantala Konda, A2-Banavath Bichya, A3-Banavath Pandu")
    assert r2["confidence"] == "low"
    assert "missing_leading_marker" in r2["warnings"]
    assert r2["candidate_segments"] == ["Banavath Bichya", "Banavath Pandu"]


def test_a_code_existing_formats_unaffected_by_hyphen_extension():
    """Task Test 9 -- every previously-supported marker format (plain N.,
    N), A-code period/paren/colon, mixed N.+N) sequencing) still behaves
    exactly as before the hyphen extension."""
    assert detect_multi_accused("1) Abhishek Kumar, 2) Golla Srinivasulu")["confidence"] == "high"
    assert detect_multi_accused("A1) Ravi Kumar, A2) Suresh")["confidence"] == "high"
    assert detect_multi_accused("A-1: Person A, A-2: Person B")["confidence"] == "high"
    assert detect_multi_accused("A-1: Cheekati Srinivas")["confidence"] == "none"
    assert detect_multi_accused("A-1")["confidence"] == "none"


def test_a_code_hyphen_sequence_separate_from_extracted_name():
    """Task Test 10 -- the sequence number lives only in label_number /
    segment_index (and, one layer up, split_segment_index on the built
    accused row); the extracted/display name never carries it."""
    r = detect_multi_accused("A1-Gantala Konda, A2-Banavath Bichya, A3-Banavath Pandu")
    assert r["confidence"] == "high"
    for segment in r["segments"]:
        assert isinstance(segment["label_number"], int)
        assert str(segment["label_number"]) not in segment["raw_text"]
        assert "A" + str(segment["label_number"]) not in segment["raw_text"]

    person_rows, accused_rows, _, parsed = build_split_rows(
        _parent(), "A1-Gantala Konda, A2-Banavath Bichya, A3-Banavath Pandu",
    )
    assert parsed["confidence"] == "high"
    assert [p["full_name"] for p in person_rows] == [
        "Gantala Konda", "Banavath Bichya", "Banavath Pandu",
    ]
    assert [a["split_segment_index"] for a in accused_rows] == [1, 2, 3]


def test_a_code_missing_leading_marker_downgrades_to_low_not_lost():
    """Real production shapes (S.No. 63, 68): the FIRST accused in the
    list has no A-code at all ("Bishan Singh"), only the second/third
    onward do ("A2.", "A3."). Auto-splitting from A2 would silently drop
    "Bishan Singh" entirely -- so this stays "low" and non-destructive,
    but the found segments are still surfaced (not silently discarded)
    so a reviewer can see exactly what WAS found."""
    r = detect_multi_accused(
        "Bishan Singh, A2. Karnati Sharath Kumar, A3. Badari Sai Reddy",
    )
    assert r["confidence"] == "low"
    assert r["segments"] == []
    assert "missing_leading_marker" in r["warnings"]
    assert r["candidate_segments"] == ["Karnati Sharath Kumar", "Badari Sai Reddy"]

    four_way_and = detect_multi_accused(
        "Dudekula Moulali, A2. Rajesh, A3. Boddu Omkar and A4. Subramanya Raj Kumar",
    )
    assert four_way_and["confidence"] == "low"
    assert "missing_leading_marker" in four_way_and["warnings"]
    assert four_way_and["candidate_segments"] == ["Rajesh", "Boddu Omkar", "Subramanya Raj Kumar"]


def test_n_dot_paren_punctuation_variant_now_detected():
    """Confirmed gap (audit B-3, real record S.No. 10): "1)." -- a
    close-paren immediately followed by a period -- was invisible to the
    old single-character punctuation class. Four unambiguous, comma-
    separated, sequential-from-1 names must now split at high
    confidence."""
    r = detect_multi_accused(
        "1). Divi Sampath, 2). Syed Ameer Ali, 3). Bebri Koushal Naik, 4). Kattimani Mandira",
    )
    assert r["confidence"] == "high"
    assert [s["raw_text"] for s in r["segments"]] == [
        "Divi Sampath", "Syed Ameer Ali", "Bebri Koushal Naik", "Kattimani Mandira",
    ]
    assert [s["label_number"] for s in r["segments"]] == [1, 2, 3, 4]


def test_space_separated_numbered_list_flagged_low_not_lost():
    """Confirmed gap (audit B-2, real record S.No. 9): a numbered list
    with NO punctuation separator between items at all -- "1. Name 2.
    Name 3. Name 4. Name" -- was previously completely invisible (not
    even flagged "low"). The weak (bare-whitespace) marker boundary now
    detects it, but -- being a strictly weaker signal than a comma/
    semicolon/"and" boundary -- the result is capped at "low", never
    auto-split, with every segment still surfaced for review."""
    r = detect_multi_accused(
        "1. Bontha Chandramouli 2. Bathula Santhosh Reddy 3. Thodusu Mallesh 4. K.Anil",
    )
    assert r["confidence"] == "low"
    assert r["segments"] == []
    assert "weak_space_boundary" in r["warnings"]
    assert r["candidate_segments"] == [
        "Bontha Chandramouli", "Bathula Santhosh Reddy", "Thodusu Mallesh", "K.Anil",
    ]


def test_weak_boundary_never_promotes_to_high_even_when_otherwise_perfect():
    """A single weak-boundary marker anywhere in an otherwise textbook-
    perfect sequential pack (strictly 1,2,3, every segment plausible)
    still caps the whole result at "low" -- the guard is applied
    unconditionally, not just when it happens to be the only problem."""
    r = detect_multi_accused("1) Ravi Kumar 2) Suresh Babu")
    assert r["confidence"] == "low"
    assert "weak_space_boundary" in r["warnings"]

    # But a comma/semicolon/"and"-bounded pack is completely unaffected.
    strong = detect_multi_accused("1) Ravi Kumar, 2) Suresh Babu")
    assert strong["confidence"] == "high"


# ---------------------------------------------------------------------------
# detect_multi_accused: ambiguous numbering stays "low", never auto-split
# ---------------------------------------------------------------------------

def test_non_sequential_numbers_low_confidence():
    r = detect_multi_accused("1) Ravi Kumar, 3) Mohan Rao")
    assert r["confidence"] == "low"
    assert r["segments"] == []
    assert "non_sequential_marker_numbers" in r["warnings"]


def test_duplicate_marker_numbers_low_confidence():
    assert detect_multi_accused("1) Ravi Kumar, 1) Mohan Rao")["confidence"] == "low"


def test_out_of_order_numbers_low_confidence():
    assert detect_multi_accused("2) Ravi Kumar, 1) Mohan Rao")["confidence"] == "low"


def test_implausible_segment_low_confidence():
    r = detect_multi_accused("1) Ravi Kumar, 2) 12345")
    assert r["confidence"] == "low"
    assert "implausible_segment" in r["warnings"]


def test_excessively_long_segment_low_confidence():
    assert detect_multi_accused("1) Ravi Kumar, 2) " + ("Suresh " * 60))["confidence"] == "low"


def test_unnumbered_and_list_flagged_low_not_split():
    r = detect_multi_accused("Raju and Shiva")
    assert r["confidence"] == "low"
    assert r["method"] == "unnumbered_candidate"
    assert r["candidate_segments"] == ["Raju", "Shiva"]
    assert r["segments"] == []


def test_unnumbered_comma_list_flagged_low_not_split():
    r = detect_multi_accused("Ramesh, Suresh")
    assert r["confidence"] == "low"
    assert r["candidate_segments"] == ["Ramesh", "Suresh"]


# ---------------------------------------------------------------------------
# detect_multi_accused: "and N others" / "and others" never fabricates people
# ---------------------------------------------------------------------------

def test_and_n_others_recorded_not_fabricated():
    r = detect_multi_accused("Ismail Khan and 5 others")
    assert r["confidence"] == "none"
    assert r["segments"] == []
    assert r["other_count"] == 5
    assert r["other_count_known"] is True


def test_and_others_unknown_count_recorded_not_fabricated():
    r = detect_multi_accused("Ismail Khan and others")
    assert r["confidence"] == "none"
    assert r["other_count"] is None
    assert r["other_count_known"] is True


def test_and_others_trailing_a_numbered_pack():
    r = detect_multi_accused("1) Ravi Kumar, 2) Mohan Rao and 5 others")
    assert r["confidence"] == "high"
    assert r["other_count"] == 5
    assert r["segments"][1]["raw_text"] == "Mohan Rao"


def test_and_prefixed_final_marker_does_not_merge_into_previous_segment():
    """Real production case (accused_id V1:6aca34e6e316abdc89ad243f34ad1ab5):
    the last item of a numbered list is introduced with "and 4." rather
    than ", 4." -- without treating "and " as a marker boundary, segment 3
    would silently absorb "and 4. Manthri Shiva sai", fabricating a single
    garbled-name person out of two real accused."""
    r = detect_multi_accused(
        " 1. Karrothu Chandra, 2. Borrothu Prakash , 3. Maddula Venkata"
        " Shiva Shekar and 4. Manthri Shiva sai",
    )
    assert r["confidence"] == "high"
    assert [s["raw_text"] for s in r["segments"]] == [
        "Karrothu Chandra",
        "Borrothu Prakash",
        "Maddula Venkata Shiva Shekar",
        "Manthri Shiva sai",
    ]
    assert [s["label_number"] for s in r["segments"]] == [1, 2, 3, 4]


def test_and_prefixed_marker_simple_two_segment_case():
    r = detect_multi_accused("1) Ramesh Kumar and 2) Suresh Babu")
    assert r["confidence"] == "high"
    assert [s["raw_text"] for s in r["segments"]] == ["Ramesh Kumar", "Suresh Babu"]


# ---------------------------------------------------------------------------
# build_split_rows: pure row-building for persons_unified/accused_unified.
# Reuses nothing from names.py/address.py here on purpose -- cleaning and
# address resolution happen later via the existing, unmodified enrichment
# pipeline once these rows are real. This module only decides identity/
# provenance of the new rows.
# ---------------------------------------------------------------------------

def test_build_split_rows_basic_two_segments():
    person_rows, accused_rows, audit_rows, parsed = build_split_rows(
        _parent(), "1) Abhishek Kumar, 2) Golla Srinivasulu",
    )
    assert parsed["confidence"] == "high"
    assert len(person_rows) == 2 and len(accused_rows) == 2 and len(audit_rows) == 2

    assert {a["crime_id"] for a in accused_rows} == {"FIR1"}
    assert {a["derived_from_accused_id"] for a in accused_rows} == {"V1:FIR1:acc1"}
    assert {a["source_system"] for a in accused_rows} == {"V1"}
    assert accused_rows[0]["accused_id"] != accused_rows[1]["accused_id"]
    assert accused_rows[0]["person_id"] == person_rows[0]["person_id"]
    assert accused_rows[0]["unlinked_person_flag"] is False

    # Raw segment text preserved verbatim on the new person row -- cleaning
    # is the existing person_enrichment pipeline's job, not this module's.
    assert person_rows[0]["full_name"] == "Abhishek Kumar"
    assert person_rows[1]["full_name"] == "Golla Srinivasulu"
    assert person_rows[0]["derived_from_person_id"] == "V1:FIR1:acc1:person"

    # The original packed text is preserved in the audit trail, never on
    # the new rows themselves (they hold only their own segment).
    assert audit_rows[0]["raw_pack_text"] == "1) Abhishek Kumar, 2) Golla Srinivasulu"
    assert audit_rows[0]["parent_accused_id"] == "V1:FIR1:acc1"
    assert audit_rows[0]["created_accused_id"] == accused_rows[0]["accused_id"]
    assert audit_rows[0]["created_person_id"] == person_rows[0]["person_id"]


def test_build_split_rows_low_confidence_and_single_produce_nothing():
    person_rows, accused_rows, audit_rows, parsed = build_split_rows(
        _parent(), "1) Ravi Kumar, 3) Mohan Rao",
    )
    assert person_rows == [] and accused_rows == [] and audit_rows == []
    assert parsed["confidence"] == "low"

    person_rows2, accused_rows2, audit_rows2, parsed2 = build_split_rows(_parent(), "Mohd Habeeb")
    assert person_rows2 == [] and accused_rows2 == [] and audit_rows2 == []
    assert parsed2["confidence"] == "none"


def test_build_split_rows_never_fabricates_from_others():
    person_rows, accused_rows, audit_rows, parsed = build_split_rows(
        _parent(), "Ismail Khan and 5 others",
    )
    assert person_rows == [] and accused_rows == [] and audit_rows == []
    assert parsed["other_count"] == 5


def test_build_split_rows_shared_address_applies_identically_to_all():
    person_rows, accused_rows, audit_rows, parsed = build_split_rows(
        _parent(), "1) Ramesh s/o Raju, 2) Suresh s/o Krishna, both R/o Hyderabad",
    )
    assert parsed["shared_address_text"] == "Hyderabad"
    assert person_rows[0]["present_address_text"] == "Hyderabad"
    assert person_rows[1]["present_address_text"] == "Hyderabad"
    assert person_rows[0]["permanent_address_text"] == person_rows[1]["permanent_address_text"]


def test_duplicate_name_segment_does_not_contaminate_sibling_segment():
    """One segment of a pack is itself an exact-duplicate name artifact
    (e.g. "China China") -- collapsing it, via the existing
    clean_person_names reused per-segment by person_enrichment, must never
    affect the sibling segment's own (correctly different) name."""
    person_rows, accused_rows, _, parsed = build_split_rows(
        _parent(), "1) China China, 2) Ravi Kumar",
    )
    assert parsed["confidence"] == "high"
    assert person_rows[0]["full_name"] == "China China"  # raw segment, untouched here
    assert person_rows[1]["full_name"] == "Ravi Kumar"

    # person_enrichment cleans each persons_unified row independently --
    # simulate that per-row call exactly as runner._person_enrichment does.
    cleaned = [clean_person_names(p["full_name"]) for p in person_rows]
    assert cleaned[0]["cleaned_full_name"] == "China"
    assert cleaned[1]["cleaned_full_name"] == "Ravi Kumar"
    assert accused_rows[0]["person_id"] != accused_rows[1]["person_id"]


def test_build_split_rows_idempotent_rerun_same_ids():
    first_person, first_accused, first_audit, _ = build_split_rows(
        _parent(), "1) Abhishek Kumar, 2) Golla Srinivasulu",
    )
    second_person, second_accused, second_audit, _ = build_split_rows(
        _parent(), "1) Abhishek Kumar, 2) Golla Srinivasulu",
    )
    assert [a["accused_id"] for a in first_accused] == [a["accused_id"] for a in second_accused]
    assert [p["person_id"] for p in first_person] == [p["person_id"] for p in second_person]
    assert [a["input_hash"] for a in first_audit] == [a["input_hash"] for a in second_audit]


def test_build_split_rows_withholds_segment_that_overlaps_existing_crime_accused():
    """FIR 869/2026 fix: a segment whose text overlaps an existing,
    non-split, non-superseded accused on the SAME crime is withheld --
    never split, never auto-linked to that existing accused (see
    etl3.merger.accused_overlap). Withholding is logged, not persisted
    anywhere -- see accused_split._log_overlap_withheld."""
    existing_crime_accused = [("acc-existing", "Ravi Kumar")]

    person_rows, accused_rows, audit_rows, parsed = build_split_rows(
        _parent(), "1) Ravi Kumar, 2) Mohan Rao",
        existing_crime_accused=existing_crime_accused,
    )
    assert parsed["confidence"] == "high"
    assert len(accused_rows) == 1  # only segment 2 ("Mohan Rao") was built
    assert person_rows[0]["full_name"] == "Mohan Rao"

    # No existing_crime_accused given (the default) -> nothing to overlap
    # against, both segments build exactly as before this parameter existed.
    person_rows2, accused_rows2, audit_rows2, parsed2 = build_split_rows(
        _parent(), "1) Ravi Kumar, 2) Mohan Rao",
    )
    assert len(accused_rows2) == 2


def test_split_child_id_changes_when_segment_text_corrected():
    before = split_child_id("acc1", 1, "Abhishek Kumar")
    after_typo_fix = split_child_id("acc1", 1, "Abhishek Kumarr")
    assert before != after_typo_fix
    assert before == split_child_id("acc1", 1, "Abhishek Kumar")


def test_build_split_rows_unlinked_parent_person_still_gets_own_split_person():
    # Parent has no linked person_id (the ~78 live V2 unlinked_person_flag
    # rows) -- a split child must still get ITS OWN new person_id rather
    # than crashing or silently reusing the (nonexistent) parent person.
    parent = _parent(person_id=None)
    person_rows, accused_rows, _, parsed = build_split_rows(
        parent, "1) Ravi Kumar, 2) Mohan Rao",
    )
    assert parsed["confidence"] == "high"
    assert person_rows[0]["person_id"] and person_rows[1]["person_id"]
    assert person_rows[0]["person_id"] != person_rows[1]["person_id"]
    assert person_rows[0]["derived_from_person_id"] is None


# ---------------------------------------------------------------------------
# diff_superseded_children: supersede-safety, never misattribute
# ---------------------------------------------------------------------------

def test_diff_keeps_unchanged_supersedes_changed():
    existing = ["X", "Y"]
    new_ids = ["X", "Z"]  # the child at Y's position was recomputed as Z
    assert diff_superseded_children(existing, new_ids) == ["Y"]


def test_diff_reordering_supersedes_both_instead_of_guessing():
    before_person, before_accused, _, _ = build_split_rows(_parent(), "1) Alpha, 2) Beta")
    after_person, after_accused, _, _ = build_split_rows(_parent(), "1) Beta, 2) Alpha")
    before_ids = [a["accused_id"] for a in before_accused]
    after_ids = [a["accused_id"] for a in after_accused]
    to_supersede = diff_superseded_children(before_ids, after_ids)
    # Reordering is lossy-but-safe: both old ids are superseded rather than
    # the module guessing "Beta moved from slot 2 to slot 1".
    assert set(to_supersede) == set(before_ids)


def test_diff_no_change_supersedes_nothing():
    assert diff_superseded_children(["X"], ["X"]) == []


def main():
    check("two numbered names", test_two_numbered_names_high_confidence)
    check("three numbered names", test_three_numbered_names_high_confidence)
    check("leading zero + semicolon", test_leading_zero_and_semicolon)
    check("mixed marker punctuation", test_mixed_marker_punctuation_still_sequential)
    check("initials and relationship preserved", test_numbered_names_with_initials_and_relationship_preserved)
    check("shared trailer split off last segment", test_shared_trailer_split_off_last_segment_only)
    check("trailer_address_text helper", test_trailer_address_text_helper)
    check("single leading index not split", test_single_leading_index_not_split)
    check("initials not mistaken for markers", test_initials_not_mistaken_for_markers)
    check("single accused-code reference still not split", test_single_accused_code_reference_still_not_split)
    check("phone/house-number digits not mistaken", test_phone_and_house_number_digits_not_mistaken_for_markers)
    check("empty and none input", test_empty_and_none_input)
    check("A-code markers split at high confidence", test_a_code_markers_split_at_high_confidence_when_unambiguous)
    check("A-code hyphen marker two segments", test_a_code_hyphen_marker_two_segments)
    check("A-code period marker two segments", test_a_code_period_marker_two_segments)
    check("A-code paren marker two segments", test_a_code_paren_marker_two_segments)
    check("A-code colon marker two segments", test_a_code_colon_marker_two_segments)
    check("A-code mixed marker formats in one string", test_a_code_mixed_marker_formats_in_one_string)
    check("legitimate hyphenated name not mistaken for A-code marker", test_legitimate_hyphenated_name_not_mistaken_for_a_code_marker)
    check("single hyphen A-code self-reference still not split", test_single_hyphen_a_code_self_reference_still_not_split)
    check("A-code hyphen malformed pack follows existing review behaviour", test_a_code_hyphen_malformed_pack_follows_existing_review_behaviour)
    check("A-code existing formats unaffected by hyphen extension", test_a_code_existing_formats_unaffected_by_hyphen_extension)
    check("A-code hyphen sequence separate from extracted name", test_a_code_hyphen_sequence_separate_from_extracted_name)
    check("A-code missing leading marker downgrades to low", test_a_code_missing_leading_marker_downgrades_to_low_not_lost)
    check("'N).' punctuation variant now detected", test_n_dot_paren_punctuation_variant_now_detected)
    check("space-separated numbered list flagged low", test_space_separated_numbered_list_flagged_low_not_lost)
    check("weak boundary never promotes to high", test_weak_boundary_never_promotes_to_high_even_when_otherwise_perfect)
    check("non-sequential numbers low confidence", test_non_sequential_numbers_low_confidence)
    check("duplicate marker numbers low confidence", test_duplicate_marker_numbers_low_confidence)
    check("out of order numbers low confidence", test_out_of_order_numbers_low_confidence)
    check("implausible segment low confidence", test_implausible_segment_low_confidence)
    check("excessively long segment low confidence", test_excessively_long_segment_low_confidence)
    check("unnumbered 'and' list flagged, not split", test_unnumbered_and_list_flagged_low_not_split)
    check("unnumbered comma list flagged, not split", test_unnumbered_comma_list_flagged_low_not_split)
    check("'and N others' recorded, not fabricated", test_and_n_others_recorded_not_fabricated)
    check("'and others' unknown count recorded", test_and_others_unknown_count_recorded_not_fabricated)
    check("'and others' trailing a numbered pack", test_and_others_trailing_a_numbered_pack)
    check("and-prefixed final marker does not merge into previous segment", test_and_prefixed_final_marker_does_not_merge_into_previous_segment)
    check("and-prefixed marker simple two-segment case", test_and_prefixed_marker_simple_two_segment_case)
    check("build_split_rows: basic two segments", test_build_split_rows_basic_two_segments)
    check("duplicate-name segment does not contaminate sibling", test_duplicate_name_segment_does_not_contaminate_sibling_segment)
    check("build_split_rows: low/none produce nothing", test_build_split_rows_low_confidence_and_single_produce_nothing)
    check("build_split_rows: never fabricate from others", test_build_split_rows_never_fabricates_from_others)
    check("build_split_rows: shared address applies to all", test_build_split_rows_shared_address_applies_identically_to_all)
    check("build_split_rows: idempotent rerun", test_build_split_rows_idempotent_rerun_same_ids)
    check("build_split_rows: withholds segment overlapping existing crime accused", test_build_split_rows_withholds_segment_that_overlaps_existing_crime_accused)
    check("split_child_id changes on text correction", test_split_child_id_changes_when_segment_text_corrected)
    check("build_split_rows: unlinked parent person handled", test_build_split_rows_unlinked_parent_person_still_gets_own_split_person)
    check("diff: keeps unchanged, supersedes changed", test_diff_keeps_unchanged_supersedes_changed)
    check("diff: reordering supersedes both", test_diff_reordering_supersedes_both_instead_of_guessing)
    check("diff: no change supersedes nothing", test_diff_no_change_supersedes_nothing)
    print("all multi-accused unit tests passed")


if __name__ == "__main__":
    main()
