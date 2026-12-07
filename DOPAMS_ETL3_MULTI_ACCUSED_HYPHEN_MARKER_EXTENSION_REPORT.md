# ETL3 Multi-Accused Marker Recognition: Hyphen Format Extension

## 1. Root cause of the missing hyphen format

`etl3/enrichment/multi_accused.py`'s `_A_CODE_MARKER_RE` already recognized three
accused-code marker terminators — period, closing parenthesis, and colon:

```python
_A_CODE_MARKER_RE = re.compile(
    r"(?P<boundary>^|[,;\n]\s*|\band\s+|(?<=\S)\s+)"
    r"\s*A-?0*(?P<label>[1-9]\d?)\s*[.):]{1,2}\s*(?=\S)",
    re.IGNORECASE,
)
```

The terminator character class `[.):]{1,2}` required one of `.`, `)`, `:` immediately
after the code digits. A bare hyphen straight into the name (`A4-Banavath Pandu`) has
no such character, so it never matched — `len(a_markers)` stayed below the 2-marker
threshold required to even attempt a split, and the string fell through to
`_unnumbered_candidates`, whose `_NAME_LIKE_RE` (`^[A-Za-z][A-Za-z.\s]{1,60}$`) also
rejects a chunk containing a digit or hyphen. Net effect: a hyphen-style pack was
invisible to `detect_multi_accused()` — not even flagged "low" for review.

This is the same `A1-Name` shape already confirmed and fixed at the single-accused
level in `DOPAMS_ETL3_NAME_NORMALIZATION_V1V2_GAP_FIX_IMPLEMENTATION_REPORT.md`
(`etl3/enrichment/names.py`'s `_ACODE_HYPHEN_NAME_RE`), but that fix only cleans an
already-separate accused's own name — it has nothing to do with *detecting* multiple
packed accused in one field, which is `multi_accused.py`'s job. A follow-up
read-only audit (prompted by "check accused_enrichment for similar gaps") confirmed
the regex gap existed but had zero live occurrences in the current V1/V2 raw data
(36,190 + 41,395 rows scanned, 0 packed hyphen-style matches) — this task closes the
gap proactively, before it has a chance to occur.

## 2. Files modified

- `etl3/enrichment/multi_accused.py` — one-character regex change plus docstring/comment updates.
- `etl3/tests/test_multi_accused.py` — 10 new regression tests, registered in `main()`.

No other file was touched. In particular, `etl3/merger/accused_split.py` (the caller
that turns `detect_multi_accused()` segments into real rows) needed **no change**:
it already copies `segment["raw_text"]` straight into `full_name` with the
label/sequence number kept separately on `segment["label_number"]` /
`accused_row["split_segment_index"]` — exactly the separation the task requires, and
it already existed for the period/paren/colon formats.

## 3. Exact marker-recognition change

```diff
 _A_CODE_MARKER_RE = re.compile(
     r"(?P<boundary>^|[,;\n]\s*|\band\s+|(?<=\S)\s+)"
-    r"\s*A-?0*(?P<label>[1-9]\d?)\s*[.):]{1,2}\s*(?=\S)",
+    r"\s*A-?0*(?P<label>[1-9]\d?)\s*[.):-]{1,2}\s*(?=\S)",
     re.IGNORECASE,
 )
```

A single character (`-`) added to the terminator class. Everything else — the
boundary group, the optional `A-?` (hyphen *between* "A" and the digits, for
"A-1" style codes — a different position in the pattern, so it cannot be confused
with the new terminator hyphen), the 2+-marker requirement, the sequential/
plausibility/weak-boundary guards in `_build_pack_result` — is untouched.

## 4. Before/after extraction examples

| Input | Before | After |
|---|---|---|
| `A1-Gantala Konda, A2-Banavath Bichya` | `confidence="none"`, 0 segments | `confidence="high"`, segments `["Gantala Konda", "Banavath Bichya"]`, labels `[1, 2]` |
| `A1. Gantala Konda, A2) Banavath Bichya, A3: Banavath Pandu, A4-Banavath Pandu` (acceptance string) | `confidence="low"` via unnumbered-candidate path on the 3 non-hyphen segments only (hyphen one invisible); or `none` depending on exact punctuation | `confidence="high"`, method `a_code_pack_v1`, segments exactly `["Gantala Konda", "Banavath Bichya", "Banavath Pandu", "Banavath Pandu"]`, labels `[1, 2, 3, 4]` |
| `A1-Gantala Konda` (single, self-referential) | `confidence="none"` | `confidence="none"` (unchanged — 2+ markers still required) |
| `Mohammed-Ali Khan` (legitimate hyphenated name, no code) | `confidence="none"` | `confidence="none"` (unchanged — pattern requires literal `A<digit>` immediately, never matches) |
| `A1-Gantala Konda, A3-Banavath Pandu` (non-sequential) | `confidence="none"` (invisible) | `confidence="low"`, `non_sequential_marker_numbers` warning (now correctly routed to review instead of silently lost) |

Verified live against the task's exact acceptance string:

```
>>> detect_multi_accused("A1. Gantala Konda, A2) Banavath Bichya, A3: Banavath Pandu, A4-Banavath Pandu")
confidence: high   method: a_code_pack_v1
['Gantala Konda', 'Banavath Bichya', 'Banavath Pandu', 'Banavath Pandu']
[1, 2, 3, 4]
```

Matches the required output exactly — no `Accused` label, code, or sequence number
in any extracted name.

## 5. Test cases added (`etl3/tests/test_multi_accused.py`)

| # | Test function | Covers |
|---|---|---|
| 1 | `test_a_code_period_marker_two_segments` | Period format reconfirmed |
| 2 | `test_a_code_paren_marker_two_segments` | Closing-paren format reconfirmed |
| 3 | `test_a_code_colon_marker_two_segments` | Colon format reconfirmed |
| 4 | `test_a_code_hyphen_marker_two_segments` | New hyphen format, two segments |
| 5 | `test_a_code_mixed_marker_formats_in_one_string` | All four formats mixed in one string == acceptance criterion |
| 6 | `test_legitimate_hyphenated_name_not_mistaken_for_a_code_marker` | Ordinary hyphenated names (`Mohammed-Ali Khan`, `Siva-Rama Krishna, Veera-Bhadra Rao`) never split |
| 7 | `test_single_hyphen_a_code_self_reference_still_not_split` | Single `A1-Name` stays `"none"` |
| 8 | `test_a_code_hyphen_malformed_pack_follows_existing_review_behaviour` | Non-sequential and missing-leading-marker hyphen packs route to `"low"` + `candidate_segments`, never auto-split |
| 9 | `test_a_code_existing_formats_unaffected_by_hyphen_extension` | Plain `N.`/`N)`, A-code period/paren/colon, and single self-reference all still behave exactly as before |
| 10 | `test_a_code_hyphen_sequence_separate_from_extracted_name` | `label_number`/`split_segment_index` never leak into `raw_text`/`full_name`; exercises `build_split_rows` end-to-end |

## 6. Test execution results

```
etl3/tests/test_multi_accused.py: 48/48 PASS (38 pre-existing + 10 new)
etl3/tests/test_accused_overlap.py: 26/26 PASS (unrelated module, re-run to confirm no coupling)
pytest etl3/tests/test_multi_accused.py etl3/tests/test_accused_overlap.py: 77 passed
```

`etl3/tests/test_enrichment.py`: 8/9 PASS, 1 pre-existing failure
(`test_ai_retry_and_success_does_not_invent_on_empty`) — confirmed via `git stash` /
re-run with this change removed that the failure reproduces identically with or
without this change (unrelated to `multi_accused.py`, lives in the AI-retry mock
plumbing). Not a regression from this task.

## 7. Confirmation that existing safeguards remain unchanged

- **A single accused record is never split into multiple people**: the 2+-marker
  gate (`if len(a_markers) >= 2:`) is untouched; `test_single_hyphen_a_code_self_reference_still_not_split`
  and the pre-existing `test_single_accused_code_reference_still_not_split` both pass.
- **A legitimate hyphen in a name is never read as a marker**: the pattern still
  requires a literal `A` immediately followed by digits before any terminator is even
  considered — a hyphen anywhere else in ordinary text never matches. Verified by
  `test_legitimate_hyphenated_name_not_mistaken_for_a_code_marker`.
- **Malformed/ambiguous patterns still go to the existing review path**, never
  silently discarded, never auto-split — `_build_pack_result`'s sequential/
  plausibility/missing-leading-marker/weak-boundary guards were not touched.
  Verified by `test_a_code_hyphen_malformed_pack_follows_existing_review_behaviour`.
- **No confidence thresholds or scoring changed** — only the set of characters that
  can terminate a marker; `_build_pack_result` (the function that computes
  confidence) was not edited.
- **No duplicate accused occurrences, no discarded source text**: `build_split_rows`
  (unmodified) still preserves `raw_pack_text` on the audit row and only ever builds
  rows from `parse_result["segments"]`.
- **Sequence stays separate from the display name**: `label_number` /
  `split_segment_index` are populated exactly as before; `raw_text`/`full_name` never
  contain the code. Verified by `test_a_code_hyphen_sequence_separate_from_extracted_name`.

## 8. Edge cases for future review (not acted on, per scope)

- **No live packed hyphen-style occurrences exist in the current V1/V2 raw data**
  (confirmed by direct scan: 0 of 36,190 V1 + 41,395 V2 raw name values). This change
  is preventive — it closes a latent gap before it manifests, not a fix for an
  observed production incident.
- The constructed "missing leading marker" and "non-sequential" hyphen examples in
  Test 8 are synthetic (hand-built to prove the guard still applies to the new
  terminator) — no real record of this exact shape was found in the data scanned.
- Out of scope, and untouched, per the brief: `person_enrichment` name cleaning,
  `clean_person_names()`, `accused_enrichment` schema, alias-name processing,
  `derive_accused_code_from_fir()`, confidence thresholds, crime-level overlap
  detection, duplicate prevention/identity matching, human-review routing, DB
  schema/migrations, frontend display.

## 9. Confirmations

- **No raw source values touched.** This module only reads `raw_full_name`/
  `accused_name` strings passed to it; nothing here writes to the database.
- **No migrations, no ETL runs, no AI backfills executed.** This was a pure code +
  unit-test change, validated entirely in-process with constructed strings — no
  database connection was opened for this task.
- **No deployment.** Changes exist only in the working tree (not committed), per the
  brief's "do not deploy" instruction.

## 10. Git diff summary

```
 etl3/enrichment/multi_accused.py |  28 ++++++---   (1 regex char + docstring/comments)
 etl3/tests/test_multi_accused.py | 133 +++++++++++++++++++   (10 new tests + registration)
 2 files changed, 153 insertions(+), 8 deletions(-)
```
