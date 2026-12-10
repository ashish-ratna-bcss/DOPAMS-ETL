-- Client-approved origin taxonomy for the 28 standard_name values left
-- unmapped by 023_drug_origins.sql (client sheet only covered 25).
--
-- Approval: client approved the full suggested-bucket list on 2026-12-10,
-- including the opioid-analgesic names (Fentanyl/Tramadol/Tapentadol/
-- Pentazocine/Butorphanol/Oxycodone) that were flagged as a judgment call
-- between Semi-Synthetic and Synthetic rather than a client-sourced fact.
--
-- 22 of the 28 get an origin here (21 Synthetic + 1 Natural). The
-- remaining 6 are deliberately left unmapped (no row inserted -- absence
-- from kb.drug_origins already resolves to NULL via DrugKB.resolve_origin,
-- same as today's RAW MATERIALS/Unidentified Substance):
--   RAW MATERIALS, Raw Material, Toddy (Adulterated/Spurious),
--   Unidentified Substance, Unknown, Hexamethylenetetramine (precursor)

INSERT INTO kb.drug_origins (standard_name, drug_origin, source_note) VALUES
    -- Natural
    ('Magic Mushrooms', 'Natural', 'client_approved_2026_12_remaining'),
    -- Synthetic -- benzodiazepines / sedative-hypnotics
    ('Nitrazepam', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Clonazepam', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Midazolam', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Etizolam', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Nordiazepam', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Zolpidem', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Chlordiazepoxide', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Benzodiazepine', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Barbiturates', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Chloral Hydrate', 'Synthetic', 'client_approved_2026_12_remaining'),
    -- Synthetic -- stimulants / other synthetics
    ('Mephentermine', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Mephedrone', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Phencyclidine (PCP)', 'Synthetic', 'client_approved_2026_12_remaining'),
    -- Synthetic -- opioid analgesics (client approved as Synthetic rather
    -- than Semi-Synthetic; see note above)
    ('Fentanyl', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Tramadol', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Tapentadol', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Pentazocine', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Butorphanol', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Oxycodone', 'Synthetic', 'client_approved_2026_12_remaining'),
    -- Synthetic -- generic tablet/formulation buckets
    ('Spasmo Proxyvon', 'Synthetic', 'client_approved_2026_12_remaining'),
    ('Other Tablets', 'Synthetic', 'client_approved_2026_12_remaining')
ON CONFLICT (standard_name) DO UPDATE SET
    drug_origin = EXCLUDED.drug_origin,
    source_note = EXCLUDED.source_note,
    updated_at = now();
