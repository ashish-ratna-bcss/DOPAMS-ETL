-- New verified kb.drug_categories raw_name aliases for slang/abbreviated
-- names of existing standards, found during the same drug_origin backfill
-- audit as 026. Unlike 026 (literal typos), these are interpretation --
-- documented street slang / common abbreviations -- reviewed and
-- explicitly approved before being added.
--
--   Smack                                             -> Heroin   (common slang)
--   HAFEEM (Afeem, Hindi/Urdu for opium)               -> Opium
--   MD (common Indian slang, "meow meow")              -> Mephedrone
--   OG, OG Drug (abbreviation; OG Ganja is already a standard here)
--                                                       -> OG Ganja
--   Amp (also covers AMP -- case-insensitive match)     -> Amphetamine
--   hemp (also covers Hemp)                             -> Ganja Plant
--   Yaba (also covers YABA; meth+caffeine tablets)      -> Methamphetamine
--   Bangu (bhang/bangi, South Asian term for cannabis)  -> Ganja
--   Buprenorphine 2mg & Naloxone 0.5mg Sublingual Tablets IP
--       -> Buprenorphine (the controlled substance of interest in this
--          combination product; Naloxone is the abuse-deterrent
--          antagonist, not itself a drug of concern here)
--
-- One raw_name per distinct term is sufficient: DrugKB.lookup matches
-- case-insensitively (kb.py lowercases both sides), so a single row
-- here (e.g. 'amp') already catches 'Amp' and 'AMP' alike in future data.

INSERT INTO kb.drug_categories (raw_name, standard_name, category_group, is_verified, raw_name_clean) VALUES
    ('Smack', 'Heroin', 'Heroin', true, 'smack'),
    ('HAFEEM', 'Opium', 'Opium', true, 'hafeem'),
    ('MD', 'Mephedrone', 'Mephedrone', true, 'md'),
    ('OG', 'OG Ganja', 'Ganja', true, 'og'),
    ('OG Drug', 'OG Ganja', 'Ganja', true, 'ogdrug'),
    ('Amp', 'Amphetamine', 'Amphetamine', true, 'amp'),
    ('hemp', 'Ganja Plant', 'Ganja', true, 'hemp'),
    ('Yaba', 'Methamphetamine', 'Methamphetamine', true, 'yaba'),
    ('Bangu', 'Ganja', 'Ganja', true, 'bangu'),
    ('Buprenorphine 2mg & Naloxone 0.5mg Sublingual Tablets IP', 'Buprenorphine', 'Buprenorphine', true,
     'buprenorphine2mgnaloxone05mgsublingualtabletsip')
ON CONFLICT (raw_name) DO NOTHING;
