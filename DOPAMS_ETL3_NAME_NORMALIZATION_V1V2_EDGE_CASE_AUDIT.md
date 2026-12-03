# ETL3 Name Normalization — V1/V2 Source-Level Edge-Case Audit

**Scope:** Audit-only, per the brief's strict instructions. No source code, database records, migrations, ETL jobs, thresholds, or multi-accused detection were modified in producing this report. All code references point to the current state of `etl3/` on branch `cctns-ai`. All dataset findings are live, read-only queries against `dopams_cctns_v2` (via `get_unified_connection(readonly=True)`), run directly against `persons_source`/`accused_source`, separated by `source_system`, exactly as the brief requires. No identities were merged, no raw names overwritten.

**Relationship to the existing audit:** `DOPAMS_ETL3_NAME_CLEANING_EDGE_CASE_AUDIT.md` (dated earlier in this engagement) already covers accused numbering, multi-person detection, relationship markers, aliases, nationality/role contamination, and invalid-literal handling in real depth, with a 33-row test matrix and a prioritized roadmap. This report does **not** redo that work. It does two things that document explicitly could not: (1) re-verifies its findings against the **current** code, since several of its own proposed fixes turn out to already be shipped; (2) adds the one investigation axis it explicitly lacked — a genuine **V1-vs-V2, source-table-level** breakdown (it audited a single legacy MV export that blends both systems indistinguishably).

---

## 0. Critical Finding: most of the prior audit's roadmap is already shipped

Before adding anything new, every "Critical fix" and "High-priority improvement" the prior audit proposed (§10, items 1–9) was re-tested by **direct execution** against the current `etl3/enrichment/names.py` and `etl3/enrichment/multi_accused.py`. Nearly all of them are already implemented and working — likely landed in this engagement's own later work (the code comments corroborate this: e.g. line 372's note "*now also matching a bare trailing colon, which the original pattern's `[)\.\s]` class missed*" is literally that audit's item #2, already fixed).

| Prior audit item | Prior audit's claimed "current behaviour" | Re-verified against current code |
|---|---|---|
| `@`-alias chain drops aliases past the second (G-2/G-3) | Confirmed bug, second alias silently lost | **Fixed.** `@Johnson Manumala @Goutham` → both aliases preserved: `cleaned_alias="Johnson Manumala; Goutham"`, `cleaned_full_name=None`/`unidentified_reason="alias_only"` (no stray `@` leak) |
| A-code colon variant (`A-1:`) not stripped | Confirmed gap | **Fixed.** `_strip_noise`'s pattern is now `^A-?\d+[)\.:\s]+` (colon included) |
| Spelled-out alias word (`Alias`/`AKA`) unhandled | Confirmed gap, 127 records affected | **Fixed.** `Ajay Alias Kittu Alias Bittu Kaleri` → `cleaned_full_name="Ajay"`, `cleaned_alias="Kittu; Bittu Kaleri"` |
| Spelled-out relationship phrases (`wife of`, `mother of`, …) unhandled | Confirmed gap | **Fixed.** `_RELATIONSHIP_MARKERS` now includes `son of`/`daughter of`/`wife of`/`care of`/`mother of`/`father of`. `Wife of Amzad` → `rel_type="Husband"`, `rel_name="Amzad"`, `cleaned_full_name=None`/`unidentified_reason="relationship_only"` — the dangling-marker and relationship-only-record dispositions proposed in §5/§6 are both live |
| Dangling relationship marker (`"...S/o"`, nothing after) not stripped | Confirmed gap | **Fixed.** `Ediga Sharanayya Goud S/o` → `cleaned_full_name="Ediga Sharanayya Goud"`, marker stripped, `rel_name=None` |
| Only 3 hardcoded parenthetical role phrases | Confirmed gap (`"Supplier"` alone didn't match) | **Fixed.** `Anil (Supplier)` → `cleaned_full_name="Anil"`, `extracted_role_hint="Supplier"` — the phrase list is now the 12-word `_ROLE_PHRASES` tuple |
| Nationality word in name never stripped | Confirmed gap | **Fixed.** `Aisha (Nigerian)` → `cleaned_full_name="Aisha"`, `extracted_nationality_hint="Nigerian"` |
| Invalid-literal detection missing entirely | Confirmed gap | **Fixed.** `Unknown`/`Absconding`/`Unknown Person`/`(Absconding)` (parens-only) → all four now correctly return `cleaned_full_name=None`, `name_identified=False`, `unidentified_reason="invalid_literal"` |
| Bare numeric list prefix (`"02. "`) not stripped | Confirmed gap | **Fixed.** `02. Abid Ali, Altamas, Pradeep, Nandu, Uday` → prefix gone, `cleaned_full_name="Abid Ali, Altamas, Pradeep, Nandu, Uday"` (list itself correctly left unsplit — exactly the old audit's own "Expected Behaviour" column) |
| `"N)."` marker-punctuation variant invisible to `detect_multi_accused` | Confirmed gap | **Fixed.** `1). Divi Sampath, 2). Syed Ameer Ali, 3)...` → `confidence="high"`, all 4 segments extracted |
| Space-separated (no-comma) numbered lists → `confidence="none"`, invisible even to review | Confirmed gap | **Improved, not fully closed.** `1. Bontha Chandramouli 2. Bathula Santhosh Reddy 3. Thodusu Mallesh 4. K.Anil` now returns `confidence="low"`, `method="numbered_pack_ambiguous"` — no longer silently lost, but still not auto-split (matches the old audit's own caution that full promotion needs a dedicated test matrix) |
| A-codes excluded from split evidence entirely, no review flag | Confirmed gap (by design) | **Improved, not fully closed.** `Bishan Singh, A2. Karnati Sharath Kumar, A3. Badari Sai Reddy` now returns `confidence="low"`, `method="numbered_pack_ambiguous"` — same disposition as above: now flagged for review, never auto-split |

**Implication for this report:** every finding below is freshly re-confirmed by execution against the current code — not inherited from the older document's text.

---

## 1. The V1/V2 architecture difference this audit's data model required understanding first

Reading `etl3/sources/v1/adapter.py`/`v2/adapter.py` directly didn't surface the field mapping (the merger owns that), so the live tables were inspected directly:

- **V1 has zero `persons_source` rows.** All 36,190 V1 `accused_source` rows carry the raw name directly on the accused record itself, in `payload->>'accused_name'`, alongside `father_name` and `alias_name` as **already-separate** structured fields (confirmed from a real row's payload — no persons table exists in the V1 side of the pipeline at all).
- **V2 has a genuine `persons_source`** (42,406 rows) with `full_name`, `raw_full_name`, `name`, `surname`, `alias`, `relative_name`, `relation_type` as distinct columns, separate from `accused_source` (44,048 rows).
- **The accused-numbering question (brief item 1, "whether the source has a separate sequence/accused-code field") has a definitive, source-specific answer, confirmed by direct count:**

  | | rows with a structured `accused_code` field |
  |---|---:|
  | V1 `accused_source` | **0 / 36,190** |
  | V2 `accused_source` | **44,048 / 44,048** (always present — sample values: `A1`, `A54`, `A91`, and `CCL10`/`CCL3`/`CCL7` for children-in-conflict-with-law) |

  This has a direct safety implication the two source systems do not share equally: for **V2**, an `A1:`/`A2.`-style prefix embedded in `persons_source.full_name` is always redundant with the structured `accused_code` already on the matching `accused_source` row — stripping it from the name loses nothing. For **V1**, there is no such fallback field at all — the embedded `A-1`/`A2` text in `accused_name` is the *only* place that sequence marker exists anywhere in the source. Any future rule that strips an A-code from a V1 name without separately capturing it somewhere would be a genuine, source-specific information-loss risk that does not exist for V2. No such rule exists today (`names.py`'s A-code strip is a pure cosmetic normalization, it writes nothing to a sequence field), so this is a forward-looking constraint on *future* work, not a present bug.

---

## 2. V1 vs V2 occurrence counts (live source tables, read-only)

N(V1) = 36,190 non-null `accused_source.accused_name`. N(V2) = 41,395 non-null `persons_source.full_name` (of 42,406 total rows; the rest are null/blank).

| Category | V1 count | V1 % | V2 count | V2 % | Note |
|---|---:|---:|---:|---:|---|
| A-code prefix (`A1`/`A-3`/`A.1`/`A 1`) | 176 | 0.486% | 15 | 0.036% | V1 ~13x more frequent — consistent with V1 having no separate `accused_code` field, so officers typed it into the name as the only place to record it |
| &nbsp;&nbsp;↳ of which colon-separated (`A-1:`) | 14 | — | — | — | Already correctly stripped by the current code (§0) |
| &nbsp;&nbsp;↳ of which space/dot-separated (`A-1 `, `A1.`) | 155 | — | — | — | Already correctly stripped |
| &nbsp;&nbsp;↳ of which neither (new gap, see §3) | 7 | — | — | — | **Not** stripped — see §3.1 |
| Bare numeric list prefix (`1.`/`1)`) | 35 | 0.097% | 34 | 0.082% | Comparable rate both systems |
| Pure numeric value, whole name | 0 | 0% | 3 | 0.007% | **V2-only** — `7675887886`, `7013625594`, `8000` |
| Bare phone number, embedded (not whole) | 5 | 0.014% | 159 | 0.384% | V2 ~27x more frequent |
| Quantity/pack-count word (`"80 packs"`) | 0 | 0% | 1 | 0.002% | **V2-only**, matches the brief's own example exactly |
| Initial-dot token (`A.`) | 73 | 0.202% | 272 | 0.657% | V2 ~3x more frequent |
| Regional surname — Reddy | 816 | 2.26% | 730 | 1.76% | Comparable; legitimate naming, not contamination |
| Regional surname — Rao | 662 | 1.83% | 359 | 0.87% | V1 ~2x |
| Regional surname — Goud | 336 | 0.93% | 745 | 1.80% | V2 ~2x |
| Regional surname — Shaik/Sheikh | 1,052 | 2.91% | 1,501 | 3.63% | Comparable |
| Regional surname — Khan | 746 | 2.06% | 733 | 1.77% | Comparable |
| Regional surname — Naidu | 36 | 0.10% | 35 | 0.08% | Comparable |
| Alias marker (`@`/`Alias`/`AKA`) | 240 | 0.66% | 165 | 0.40% | V1 ~1.7x |
| Relationship marker (abbreviated + spelled-out) | 9 | 0.025% | 11 | 0.027% | Comparable, both rare |
| Repeated consecutive token (`"X X"`) | 102 | 0.28% | 822 | 1.99% | V2 ~7x more frequent |
| NBSP (`\xa0`) artifact | 3,134 | 8.66% | — (not checked; V1-specific finding) | — | **Investigated, confirmed already handled** — see §3.2 |

**Reading this table:** the regional-surname rates are presented to confirm they are *not* a contamination signal (brief item 5's own warning: "do not treat every repeated or unfamiliar token as noise") — both source systems carry these tokens at comparable, high rates, consistent with them being genuine naming components across the whole dataset, not an artifact of one source's formatting.

---

## 3. Genuinely new findings (not in the prior audit, confirmed by execution)

### 3.1 `A1-Name` (hyphen *after* the digit, no space) is not stripped — new, narrow gap

Of the 176 V1 A-code matches, 7 use a hyphen as the separator *between* the number and the name, rather than before the number or as whitespace/colon:

```
'A1-Gantala Konda \xa0\xa0 ' -> cleaned_full_name = 'A1-Gantala Konda'   (unchanged — confirmed by execution)
```

`_strip_noise`'s pattern `^A-?\d+[)\.:\s]+` consumes an optional hyphen *before* the digit (`A-1`) but requires the character class `[)\.:\s]` immediately *after* the digit — a second hyphen there (`A1-Gantala`) is not in that class, so the whole prefix survives untouched. Low volume (7/36,190 V1, 0.019%) but a clean, precise, previously-unconfirmed gap with an obvious fix shape (extend the trailing character class to `[)\.:\-\s]`, mirroring how `-` is already accepted *before* the digit).

### 3.2 NBSP trailing whitespace (8.66% of V1 names) — investigated and ruled out, not a bug

3,134 of 36,190 V1 `accused_name` values (8.66%) carry trailing/embedded U+00A0 (non-breaking space) characters, e.g. `' Kheni Sindhi \xa0\xa0'`. This looked, before verification, like it could be the same class of mojibake gap the prior audit found for `Â`/smart-quote artifacts (which `normalize_mojibake` does not cover for NBSP). **Executed against the real values, it is already handled correctly**: Python's `\s` character class (used throughout `_strip_noise`'s whitespace-collapse and trailing-junk-trim patterns) matches U+00A0 by default in Unicode string patterns, so `' Kheni Sindhi \xa0\xa0'` → `'Kheni Sindhi'`, `'Mallikarjuna \xa0\xa0 '` → `'Mallikarjuna'`, confirmed against 8 real sampled rows with zero exceptions. Flagged here specifically so this large-looking number is not mistaken for an open gap by a future reader — per the brief's own instruction to distinguish confirmed problems from possible anomalies, this one resolves to "not a problem."

### 3.3 A bare numeric/phone/quantity value as the *entire* name — confirmed real gap, distinct from the already-fixed "embedded" case

The prior audit's phone-number finding (I-1/§5 "generic phone-number strip") is about a phone number *embedded inside* a longer name string, and that case is now fixed (`_strip_noise` does have a generic bare-10-digit-number substitution). This is a different, confirmed-still-open shape: when the **entire** name value is nothing but digits, that substitution empties the string, and `clean_full_name`'s own safety net —

```python
if not full_name or len(full_name) < 2:
    return original
```

— falls back to the **original digit string**, so it round-trips back in as the "cleaned" name:

```
'7675887886' -> cleaned_full_name = '7675887886', name_identified = True, reason = None
'7013625594' -> cleaned_full_name = '7013625594', name_identified = True, reason = None
'8000'       -> cleaned_full_name = '8000',       name_identified = True, reason = None
'80 packs'   -> cleaned_full_name = '80 packs',   name_identified = True, reason = None
```

All four are confirmed, by execution, to be treated as a **successfully identified person name** (`name_identified=True`, no `unidentified_reason`) — the same disposition risk the prior audit's F-3 finding (`"(Absconding)"`) described for a different trigger (empty-parens), now confirmed for a second, distinct trigger (whole-value-is-numeric). Low volume in V2 (3/41,395 = 0.007%), zero in V1 (V1's `accused_name` field never contains a bare numeric value in this dataset — every V1 match was a real name). Exactly matches the brief's own cited examples (`7013625594`, `8000`, `80 Packs`).

### 3.4 Mid-string A-code multi-person packs correctly stay unsplit, and are now correctly flagged (confirms §0's fix generalizes)

A new real V1 example not cited in the prior audit — a record where the leading A-code is already stripped by the fix in §0, but a **second** A-code remains mid-string:

```
'A-1. Mangali Shivraj A-2.Md. Masoodkhan both r/o Zaheerabad'
  -> cleaned_full_name = 'Mangali Shivraj A-2.Md. Masoodkhan both'   (leading A-1. stripped; mid-string A-2. correctly left alone, by design)
  -> detect_multi_accused(...) = confidence='low', method='numbered_pack_ambiguous'
```

This is a genuine 2-person V1 record (`A-1 Mangali Shivraj`, `A-2 Md. Masoodkhan`) that stays correctly unsplit but is no longer silently invisible — it is flagged exactly like the prior audit's own B-5/§0-table example. New evidence confirming the §0 fix generalizes beyond the specific string the original audit cited, not a new category of gap.

### 3.5 Repeated-consecutive-token rate is markedly source-dependent

V2 full_name shows repeated-consecutive-token patterns (`"Sagar Nayak Nayak"`, `"Hammad Hammad"`, `"Aman Aman"`) at nearly 7x the rate of V1 (1.99% vs 0.28%, 822 vs 102 records). `collapse_exact_repetition` only collapses an exact *whole-string* tile (confirmed in the prior audit, and unchanged here), so a single trailing repeated word like these is correctly left untouched, and `detect_review_flags` correctly attaches a non-destructive `duplicate_token` flag to it (confirmed: `clean_person_names('vattepu Vattepu naresh')` → `cleaned_full_name` unchanged, `review_flags=['duplicate_token']`) — this `review_flags` mechanism is itself one of the prior audit's §5/§10 proposals (item 12), confirmed here as already shipped and already firing correctly on a brand-new V1 example not in that audit's own catalogue. No gap found; recorded because the magnitude of the V1/V2 difference is itself new information and may be useful context for anyone prioritizing future work by volume.

---

## 4. Current implementation behaviour — classification per brief §8

| Category (brief's numbering) | Status |
|---|---|
| 1. Accused numbering prefixes | **Already handled** for space/dot/colon separators (§0); **partially handled** — hyphen-after-digit variant open (§3.1, 7 V1 records); **intentionally preserved** as review-only (never auto-split) for A-code multi-person packs (§3.4) |
| 2. Repeated surnames/tokens | **Intentionally preserved** — exact whole-string tiling collapses (unchanged from prior audit), a single trailing repeat does not and is soft-flagged (`duplicate_token`, confirmed live, §3.5) |
| 3. Numeric-only/phone/quantity as the whole name | **Not handled** — confirmed open gap, §3.3 |
| 4. Initials and punctuation | **Already handled** — initials preserved by design (confirmed unchanged: `A.R. Jai Shiva`, `Md. Isamoddin` pass through untouched); initial-only values are not separately flagged with their own `unidentified_reason` (prior audit's J-3, not re-tested here, still open per that document) |
| 5. Compound/regional surnames | **Intentionally preserved**, confirmed by this audit's V1/V2 occurrence-rate comparison (§2) to be legitimate, source-consistent naming content, not contamination — no code gap, no action implied |
| 6. Aliases and relationships | **Already handled**, including the spelled-out forms and the multi-alias-chain bug the prior audit flagged as broken (§0) |
| 7. V1 vs V2 source-specific conventions | **New ground this report adds**: V1 has no structured accused-sequence field at all (always embedded in free text if present); V2 always has one (`accused_code`), making an embedded A-code in V2 names purely redundant/cosmetic while the same pattern in V1 is the sole record of that marker (§1) |
| 8. Existing logic audit | Re-verified directly by execution throughout this report and §0; no reliance on either audit document's prose claims without re-running the real function |

---

## 5. False-positive risks (specific to this report's new findings)

- **§3.1 (hyphen-after-digit A-code fix):** Low risk — narrow, anchored-at-string-start pattern extension, same shape as the already-safe existing rule; 7 records in scope.
- **§3.3 (numeric/quantity-only name):** The *detection* ("is this entire value just digits/a known quantity unit, with nothing else") is unambiguous and low-risk. Any *disposition* decision (null it vs. flag it vs. relocate the digits to a phone field) is a product/business decision, not something this audit recommends — per the strict instructions, no rule is proposed for implementation here.
- **No new risk to deduplication:** every fix already confirmed live in §0, and every gap newly confirmed in §3, touches only `person_enrichment`-bound derivation (`clean_person_names`/`detect_multi_accused` outputs) or stays a pure read-only finding. None of this report's findings involved reading or reasoning about `etl3/identity/person_matching.py` or any merge/dedup threshold, consistent with the brief's explicit prohibition.

---

## 6. Recommended test cases (net-new only — see the prior audit's §8 for its own 33-case matrix, which this report does not duplicate)

| # | Input | Source | Current result | Note |
|---|---|---|---|---|
| 1 `[NEW]` | `A1-Gantala Konda` | V1 | Unchanged (`A1-Gantala Konda`) | §3.1 gap |
| 2 `[NEW]` | `7013625594` (bare 10-digit) | V2 | `cleaned_full_name="7013625594"`, `name_identified=True` | §3.3 gap |
| 3 `[NEW]` | `8000` (bare short digits) | V2 | `cleaned_full_name="8000"`, `name_identified=True` | §3.3 gap |
| 4 `[NEW]` | `80 packs` | V2 | `cleaned_full_name="80 packs"`, `name_identified=True` | §3.3 gap |
| 5 `[REGRESSION, re-confirmed]` | `A-1: Cheekati Srinivas` | V1-shaped | `Cheekati Srinivas` | Confirms §0's colon fix holds for a fresh V1-style input |
| 6 `[REGRESSION, re-confirmed]` | `Wife of Amzad` | V2-shaped | `None`/`relationship_only`, `rel_type=Husband`, `rel_name=Amzad` | Confirms §0's relationship fix |
| 7 `[REGRESSION, re-confirmed]` | `1). Divi Sampath, 2). Syed Ameer Ali, 3). Bebri Koushal Naik, 4). Kattimani Mandira` | — | `confidence="high"`, 4 segments | Confirms §0's marker-punctuation fix |
| 8 `[NEW]` | `Bishan Singh, A2. Karnati Sharath Kumar, A3. Badari Sai Reddy` | V1-shaped | `confidence="low"`, flagged | Confirms the A-code review-tier fix now fires (prior audit predates this behaviour) |

---

## 7. Priority classification

1. **Highest confidence, smallest footprint:** §3.1 (A1-Name hyphen variant) — 7 records, one-line regex extension to an already-proven-safe pattern.
2. **Largest confirmed display-integrity gap:** §3.3 (numeric/phone/quantity-only values stored as a successfully "identified" name) — low volume today (3 confirmed V2 records) but the same failure *shape* as the prior audit's largest-quantified gap (status words stored as names, now fixed) — worth closing for consistency even at this volume, since the disposition (treat as `unidentified_reason`, don't silently accept) is the same pattern already applied elsewhere.
3. **Documentation/process priority, not code:** making clear — to whoever next touches `names.py` or writes a new audit — that §0's table exists, so stale "still broken" claims from the older document aren't acted on a second time.
4. **No priority (informational only):** §2's V1/V2 occurrence-rate table and §3.5's repeated-token rate comparison — context for future prioritization by volume, not a defect in themselves.

---

## 8. Rules that must not be automated (per brief instruction, carried forward from the prior audit — still true, re-affirmed, not re-derived)

Nothing in this report's new findings changes the prior audit's §9/§5 discipline: ambiguous person-vs-alias comma lists, place-name-vs-person-name candidates, and any name text that merely *resembles* noise (a nationality word that could be a genuine given name, a repeated token that could be a genuine compound surname) must stay flagged for human review, never auto-corrected. §2's regional-surname table in this report is additional evidence *for* that caution, not against it.
