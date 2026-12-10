-- Natural/Synthetic/Semi-Synthetic origin for the 5 new standards added
-- in 028_drug_categories_new_standards.sql. Approved per-item:
--
--   Khat                  -> Natural    (Catha edulis, chewed plant leaves)
--   GHB                   -> Synthetic  (lab-synthesized from GBL/1,4-BD)
--   DMT                   -> Natural    (plant-sourced in this KB's context --
--                                        "DMT (Changa)" names a plant-material
--                                        smoking blend; pure synthesized DMT
--                                        would be Synthetic, but that is not
--                                        what the source records describe)
--   Synthetic Cathinones  -> Synthetic  (lab-made cathinone derivatives)
--   Pregabalin            -> Synthetic  (fully synthetic GABA-analogue
--                                        pharmaceutical, brand name Lyrica)

INSERT INTO kb.drug_origins (standard_name, drug_origin, source_note) VALUES
    ('Khat', 'Natural', 'client_approved_2026_12_new_standard'),
    ('GHB', 'Synthetic', 'client_approved_2026_12_new_standard'),
    ('DMT', 'Natural', 'client_approved_2026_12_new_standard'),
    ('Synthetic Cathinones', 'Synthetic', 'client_approved_2026_12_new_standard'),
    ('Pregabalin', 'Synthetic', 'client_approved_2026_12_new_standard')
ON CONFLICT (standard_name) DO UPDATE SET
    drug_origin = EXCLUDED.drug_origin,
    source_note = EXCLUDED.source_note,
    updated_at = now();
