-- 5 new standards, approved per-item (Khat/GHB/DMT/Synthetic Cathinones/
-- Pregabalin) -- real drugs found during the drug_origin backfill audit
-- that had no standard_name in kb.drug_categories at all. Each gets a
-- self-alias (canonical form) plus one alias per garbled/variant raw
-- text already seen in historical drug_extractions rows.
--
-- Pharmacological drug_category for these 5 is added in
-- etl3/enrichment/rules.py:resolve_drug_category (Khat/Synthetic
-- Cathinones -> Stimulant, DMT -> Hallucinogen, GHB/Pregabalin ->
-- Sedative/Benzodiazepine). Natural/Synthetic/Semi-Synthetic origin is
-- seeded separately in 029_drug_origins_new_standards.sql.

INSERT INTO kb.drug_categories (raw_name, standard_name, category_group, is_verified, raw_name_clean) VALUES
    ('Khat', 'Khat', 'Khat', true, 'khat'),
    ('Khat leaves', 'Khat', 'Khat', true, 'khatleaves'),
    ('Kath saplings', 'Khat', 'Khat', true, 'kathsaplings'),

    ('GHB', 'GHB', 'GHB', true, 'ghb'),
    ('Gamma Hydroxy butyrate', 'GHB', 'GHB', true, 'gammahydroxybutyrate'),
    ('Gamma Hydoxy Bueterate', 'GHB', 'GHB', true, 'gammahydoxybueterate'),

    ('DMT', 'DMT', 'DMT', true, 'dmt'),
    ('DMT (Changa)', 'DMT', 'DMT', true, 'dmtchanga'),

    ('Synthetic Cathinones', 'Synthetic Cathinones', 'Synthetic Cathinones', true, 'syntheticcathinones'),
    ('Bath salt (Synthetic Cathinones)', 'Synthetic Cathinones', 'Synthetic Cathinones', true, 'bathsaltsyntheticcathinones'),

    ('Pregabalin', 'Pregabalin', 'Pregabalin', true, 'pregabalin'),
    ('LYRICA', 'Pregabalin', 'Pregabalin', true, 'lyrica')
ON CONFLICT (raw_name) DO NOTHING;
