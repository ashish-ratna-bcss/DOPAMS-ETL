# ETL3 Name Normalization — Implementation of the Two Confirmed V1/V2 Gaps

Implements the two gaps confirmed in `DOPAMS_ETL3_NAME_NORMALIZATION_V1V2_EDGE_CASE_AUDIT.md`
(§3.1 and §3.3). Narrow, test-covered fix to `etl3/enrichment/names.py` only.
No database writes, no migrations, no ETL/backfill/reconciliation jobs were
run or need to run — this changes a pure function's logic; the next regular
enrichment pass (whenever the user chooses to run it) will pick it up.

## 1. Summary of the two fixes

**Fix 1 — `A<n>-Name` accused-number prefix.** The existing A-code strip
(`^A-?\d+[)\.:\s]+`) only recognized `)`, `.`, `:`, or whitespace as the
separator between the accused number and the name. A hyphen separator with
no following space — `"A1-Gantala Konda"` — matched none of those, so the
whole value, including the structural prefix, passed through untouched. A
second regex (`_ACODE_HYPHEN_NAME_RE`) now strips this shape, but **only**
when a letter immediately follows the hyphen — `"A1-25"` or a bare `"A1-"`
is left for the existing too-short/empty safety net to fall back on
unchanged, exactly as it already does for other over-stripped cases,
instead of guessing.

**Fix 2 — whole-value numeric/phone/quantity strings.** A value that is
*itself* a bare number (`"8000"`), a 10-digit phone number (`"7013625594"`),
or a digit+unit quantity description (`"80 packs"`) was being accepted as a
successfully "identified" name. Root cause: `_strip_noise`'s existing
bare-phone-number strip (designed to remove a number *glued onto* a real
name) reduces a value that is *only* a phone number down to `""`;
`clean_full_name`'s own empty-after-strip safety net — designed to protect
against over-stripping genuine name content — then falls back to returning
the untouched original, which in this one case *is* the noise itself. A
pure-numeric string like `"8000"` never even reaches that fallback (nothing
in `_strip_noise` touches it at all), so it was never flagged either.
`classify_noise_only` (already the mechanism behind `invalid_literal` and
`role_only`) now also recognizes a **whole-value** numeric, phone-shaped, or
quantity-shaped match and reports it through the existing
`name_identified` / `unidentified_reason` fields, with a new reason value:
**`numeric_or_quantity_only`**.

Both fixes are whole-value checks only. Neither touches `_strip_noise`'s
existing embedded-phone-number stripping, multi-accused detection, identity
matching, or any other already-passing behaviour.

## 2. Exact files changed

- `etl3/enrichment/names.py` — the two fixes (see diff in §8).
- `etl3/tests/test_enrichment.py` — two new test functions:
  `test_accused_code_hyphen_name_variant_stripped`,
  `test_whole_value_numeric_phone_and_quantity_marked_unidentified`.

No other file was touched. No schema, migration, Prisma model, or
production configuration file was changed. No new database column or
migration was added — `unidentified_reason` is an existing free-text
`VARCHAR(30)` column (see `etl3/migrations/022_person_enrichment_identity_fields.sql`,
line 81) with no enum/CHECK constraint, so the new `numeric_or_quantity_only`
value (24 characters) is a value-level addition only, not a schema change.

## 3. Before/after examples

All values below are **live** records, read via a read-only connection
(`get_unified_connection(readonly=True)`) and run directly through
`clean_person_names()` — no database write of any kind was performed.

### Fix 1 — 5 confirmed live V1 records (`accused_source.payload->>'accused_name'`)

| Raw (as stored) | Before | After |
|---|---|---|
| `'A1-Gantala Konda \xa0\xa0 '` | `'A1-Gantala Konda'` (prefix left in) | `'Gantala Konda'` |
| `'A2-Banavath Bichya \xa0\xa0 '` | `'A2-Banavath Bichya'` | `'Banavath Bichya'` |
| `'A3-Banavath Pandu \xa0\xa0 '` | `'A3-Banavath Pandu'` | `'Banavath Pandu'` |
| `'A4-Gantala Thavu \xa0\xa0 '` | `'A4-Gantala Thavu'` | `'Gantala Thavu'` |
| `'A5-Gantala Balu \xa0\xa0 '` | `'A5-Gantala Balu'` | `'Gantala Balu'` |

(The audit's original preliminary pass had estimated 7 such records from a
broader discovery-stage regex; re-running the fix's own precise match
pattern directly against live data gives an exact, reproducible count of
**5** — noted here rather than silently carrying the earlier approximate
figure forward.)

`raw_full_name` is confirmed unchanged (preserves the original, including
the trailing NBSP characters) in every case above — e.g.
`raw_full_name == 'A1-Gantala Konda \xa0\xa0 '`.

Existing supported formats are unaffected (verified against the same
`accused_name` records as before):

| Raw | cleaned_full_name |
|---|---|
| `'A-1: Md.Khaleel'` | `'Md.Khaleel'` |
| `'A1 Nyalakonda Deekshith'` | `'Nyalakonda Deekshith'` |
| `'A-1) Cheekati Srinivas'` | `'Cheekati Srinivas'` |

### Fix 2 — the 4 confirmed live V2 records (`persons_source.payload->>'full_name'`)

| Raw | Before | After |
|---|---|---|
| `'7013625594'` | `cleaned_full_name='7013625594'`, `name_identified=True` | `cleaned_full_name=None`, `name_identified=False`, `unidentified_reason='numeric_or_quantity_only'` |
| `'7675887886'` | same bug | same fix |
| `'8000'` | `cleaned_full_name='8000'`, `name_identified=True` | `cleaned_full_name=None`, `unidentified_reason='numeric_or_quantity_only'` |
| `'80 packs'` | `cleaned_full_name='80 packs'`, `name_identified=True` | `cleaned_full_name=None`, `unidentified_reason='numeric_or_quantity_only'` |

This is the complete set found in V2 `persons_source`; V1 `accused_source`
has zero such records (re-confirmed by the same query used in the earlier
audit).

A real name is never affected merely for containing digits — confirmed
unchanged: `'Aakula Harith Saranga-9959075757'` → `'Aakula Harith Saranga'`
(the embedded phone number is still stripped and the real name survives,
exactly as before this change).

## 4. Tests and results

Two new tests added to `etl3/tests/test_enrichment.py`, each covering every
item the task's "at minimum" list asked for (both fixes' examples, existing
formats staying intact, a legitimate `A`-initial name not being stripped,
raw-value preservation, the ambiguous-input fallback, and the
placeholder/invalid-literal path staying untouched).

```
python -m pytest etl3/tests/test_enrichment.py -v
```

- `test_accused_code_hyphen_name_variant_stripped` — **PASSED**
- `test_whole_value_numeric_phone_and_quantity_marked_unidentified` — **PASSED**
- All 51 other tests in the file — **PASSED**, with one exception:
  - `test_ai_retry_and_success_does_not_invent_on_empty` — **FAILED**, but
    this is a **pre-existing failure, unrelated to this change**. It
    exercises `extract_with_retry`/AI-extraction retry counting, has no
    import of or dependency on `etl3.enrichment.names`, and was confirmed
    to fail identically (same assertion, same line) by running it against
    the code via `git stash` *before* either fix was applied.

Multi-accused and overlap-detection suites — explicitly re-run to confirm
they remain green, since both fixes are adjacent to (but never call into)
that logic:

```
python -m pytest etl3/tests/test_multi_accused.py etl3/tests/test_accused_overlap.py etl3/tests/test_name_enrichment_backfill.py -v
```
→ **79 passed, 0 failed.**

Full `etl3/tests/` suite, for completeness:

```
python -m pytest etl3/tests/ -q
```
→ **474 passed, 9 failed, 2 errors.** Every one of the 9 failures/2 errors
was individually checked and confirmed to be a **live-database-state
integration test** unrelated to name normalization — row-count snapshots
drifting as the live DB has grown since the test was last pinned
(`test_chargesheet_ids_stay_source_scoped`, `test_row_counts_match_dev2`),
a bookkeeping-key assertion out of date with a newer gap-state key
(`test_gap_state_matches_known_bookkeeping`), and DB-connection/environment
checks (`test_unified_connection_resolves_correctly`,
`test_db_unusable_after_drug_failure_aborts`, two `test_phase4_consolidation`
cases, `test_views_do_not_drop_or_duplicate_rows`, and two collection
errors in `test_v1_adapter.py`/`test_v2_adapter.py`). None of these files
import `etl3.enrichment.names` or call `clean_person_names` (confirmed by
grep) — they fail identically with or without this change and are entirely
pre-existing.

**No new failures were introduced by this change.**

## 5. Unresolved ambiguity / design decisions

- **New `unidentified_reason` value.** No existing reason fits
  "this is a number/phone/quantity, not a name." A single new value,
  `numeric_or_quantity_only`, was added rather than three separate ones
  (e.g. splitting phone vs. plain-numeric vs. quantity) — the smallest
  compatible change, since all three shapes share the same downstream
  meaning (no person name present at all). No migration was needed:
  `unidentified_reason` is a plain `VARCHAR(30)` with no enum/CHECK
  constraint.
- **Quantity unit-word list is a design choice, not a literal transcription
  of the audit.** Only `"80 packs"` was a confirmed real record. To
  satisfy the task's explicit "at minimum… quantity strings such as 80
  packs" requirement with actual *coverage* rather than one hardcoded
  literal, a short, conservative list of common CCTNS seizure-quantity
  unit words was used (packs, pkts, kg, grams, bottles, units, pieces,
  nos, bags, sachets, tablets, strips, litres, boxes, cases). This is
  evidence-adjacent but not evidence-identical — flagging it explicitly
  per the task's own instruction to surface design decisions rather than
  silently extrapolate. If a narrower scope (the single literal `"80
  packs"` only) is preferred, that is a one-line change to
  `_QUANTITY_UNIT_WORDS`.
- **`"A.1 Name"` is not a currently-supported format** — confirmed by
  direct testing (`clean_person_names("A.1 Name")` returns `"A.1 Name"`
  unchanged, both before and after this change). The task brief listed it
  among "existing supported formats" to keep working, but it was never
  actually supported; nothing in this task added support for it either
  (that would be a broader accused-numbering change, out of scope). Flagged
  here rather than silently assumed.
- **Live count correction.** The prior audit's preliminary estimate of "7"
  V1 records for the hyphen-prefix shape is corrected to an exact,
  reproducible **5** in §3, based on the fix's own precise match pattern
  run directly against live data (read-only).

## 6. Confirmation: raw source data unchanged

`raw_full_name` (and the underlying `accused_source.payload` /
`persons_source.payload` rows themselves) were read-only throughout. Every
example in §3 shows `raw_full_name` preserved byte-for-byte, including
leading/trailing NBSP characters. No `UPDATE`, `INSERT`, or `DELETE`
statement was issued against any table at any point in this task.

## 7. Confirmation: no database writes, migrations, ETL jobs, or backfills executed

All database access in this task was exclusively
`get_unified_connection(readonly=True)` with `SELECT` statements, used only
to locate real examples for test evidence (§3) and to double check the
audit's preliminary count (§5). No ETL run, no enrichment/backfill job
(`run_name_enrichment_backfill.py` or otherwise), no reconciliation job, and
no migration was executed. No database schema, Prisma model, or production
configuration file was modified.

## 8. Git diff summary

```
 etl3/enrichment/names.py      |  55 ++++++++++++++++++---
 etl3/tests/test_enrichment.py |  85 ++++++++++++++++++++++++++++++++
 2 files changed, 132 insertions(+), 8 deletions(-)
```

- `names.py`: adds `_WHOLE_NUMERIC_RE`, `_QUANTITY_UNIT_WORDS`,
  `_WHOLE_QUANTITY_RE`, and one new branch inside `classify_noise_only`
  (Fix 2); adds `_ACODE_HYPHEN_NAME_RE` and one new `_strip_noise` call
  (Fix 1). No existing line of logic was removed or restructured — both
  fixes are additive.
- `test_enrichment.py`: two new test functions, inserted immediately after
  the existing `test_review_flags_are_non_destructive_signals_only` and
  before the "Regular ETL regression tests" block.

(`etl3/merger/current_state.py` also shows as modified in `git status`, but
that change predates this task entirely and was not touched here.)

Stopping here per the task's instruction — nothing was deployed, and no
ETL/backfill/migration job was executed against production or otherwise.
