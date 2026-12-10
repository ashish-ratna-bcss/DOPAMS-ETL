-- Client Natural / Synthetic / Semi-Synthetic origin taxonomy for Drugs KB.
--
-- Distinct from:
--   kb.drug_categories.category_group  (legacy family labels)
--   drug_extractions.drug_category      (pharmacological: Cannabis/Opioid/...)
--
-- Quantity thresholds (small/commercial) stay in enrichment rules.py — not here.

CREATE TABLE IF NOT EXISTS kb.drug_origins (
    standard_name  TEXT PRIMARY KEY,
    drug_origin    TEXT NOT NULL
                   CHECK (drug_origin IN ('Natural', 'Synthetic', 'Semi-Synthetic')),
    source_note    TEXT,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE kb.drug_origins IS
    'Client origin taxonomy (Natural/Synthetic/Semi-Synthetic) keyed by standard_name. '
    'Separate from category_group and pharmacological drug_category.';

ALTER TABLE drug_extractions
    ADD COLUMN IF NOT EXISTS drug_origin VARCHAR(20);

COMMENT ON COLUMN drug_extractions.drug_origin IS
    'KB origin from kb.drug_origins (Natural/Synthetic/Semi-Synthetic); nullable when unmapped.';

-- Seed from client sheet → existing (and planned) standard_name values.
-- Related cannabis products inherit Natural with Ganja. Precursors / DMT / GHB
-- omitted until those standards exist. Unidentified / RAW MATERIALS stay unmapped.
INSERT INTO kb.drug_origins (standard_name, drug_origin, source_note) VALUES
    -- Natural
    ('Ganja', 'Natural', 'client_sheet_2026'),
    ('Ganja Chocolates', 'Natural', 'client_sheet_2026'),
    ('Ganja Chocolate', 'Natural', 'client_sheet_2026'),
    ('Ganja Plant', 'Natural', 'client_sheet_2026'),
    ('OG Ganja', 'Natural', 'client_sheet_2026'),
    ('THC', 'Natural', 'client_sheet_2026'),
    ('Hashish Oil', 'Natural', 'client_sheet_2026'),
    ('Hashish/Weed Oil', 'Natural', 'client_sheet_2026'),
    ('Charas', 'Natural', 'client_sheet_2026'),
    -- Synthetic
    ('LSD', 'Synthetic', 'client_sheet_2026'),
    ('Methamphetamine', 'Synthetic', 'client_sheet_2026'),
    ('MDMA', 'Synthetic', 'client_sheet_2026'),
    ('Ecstasy', 'Synthetic', 'client_sheet_2026'),
    ('Ketamine', 'Synthetic', 'client_sheet_2026'),
    ('Alprazolam', 'Synthetic', 'client_sheet_2026'),
    ('Amphetamine', 'Synthetic', 'client_sheet_2026'),
    ('Methaqualone', 'Synthetic', 'client_sheet_2026'),
    ('Diazepam', 'Synthetic', 'client_sheet_2026'),
    ('Buprenorphine', 'Synthetic', 'client_sheet_2026'),
    -- Semi-Synthetic
    ('Opium', 'Semi-Synthetic', 'client_sheet_2026'),
    ('Morphine', 'Semi-Synthetic', 'client_sheet_2026'),
    ('Poppy Straw/Derivatives', 'Semi-Synthetic', 'client_sheet_2026'),
    ('Cocaine', 'Semi-Synthetic', 'client_sheet_2026'),
    ('Heroin', 'Semi-Synthetic', 'client_sheet_2026'),
    ('Codeine Syrup', 'Semi-Synthetic', 'client_sheet_2026')
ON CONFLICT (standard_name) DO UPDATE SET
    drug_origin = EXCLUDED.drug_origin,
    source_note = EXCLUDED.source_note,
    updated_at = now();
