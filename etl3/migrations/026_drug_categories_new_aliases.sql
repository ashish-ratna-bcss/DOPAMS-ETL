-- New verified kb.drug_categories raw_name aliases for unambiguous
-- phonetic misspellings of existing standards, found while auditing why
-- some historical drug_extractions rows were still missing a drug_origin
-- (etl3/diagnostics/_backfill_drug_origin_2026_12.py). Not a judgment
-- call -- each is a clear typo/transliteration of a name already in this
-- table (e.g. kb.drug_categories already has 'gunja' -> 'Ganja'), so
-- future AI resolution of the same spelling will now resolve correctly
-- too, not just these specific historical rows.

INSERT INTO kb.drug_categories (raw_name, standard_name, category_group, is_verified, raw_name_clean) VALUES
    ('GAAJA', 'Ganja', 'Ganja', true, 'gaaja'),
    ('GUNJAI', 'Ganja', 'Ganja', true, 'gunjai'),
    ('Gajai', 'Ganja', 'Ganja', true, 'gajai'),
    ('Gajna', 'Ganja', 'Ganja', true, 'gajna'),
    ('Gamjayi', 'Ganja', 'Ganja', true, 'gamjayi'),
    ('Gauja', 'Ganja', 'Ganja', true, 'gauja'),
    ('ghanjai', 'Ganja', 'Ganja', true, 'ghanjai'),
    ('Cheraas', 'Charas', 'Charas', true, 'cheraas'),
    ('Herion', 'Heroin', 'Heroin', true, 'herion')
ON CONFLICT (raw_name) DO NOTHING;
