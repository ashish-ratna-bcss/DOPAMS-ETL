-- Correction: 024_drug_origins_remaining.sql seeded Oxycodone as Synthetic
-- (grouped with the other opioid analgesics in the client-approved bucket
-- list). Pharmacologically it is semi-synthetic -- derived from thebaine,
-- a natural opium alkaloid -- same category as Codeine/Morphine/Heroin,
-- which are already Semi-Synthetic. Fentanyl/Tramadol/Tapentadol/
-- Pentazocine/Butorphanol are genuinely fully synthetic and are unchanged.

UPDATE kb.drug_origins
SET drug_origin = 'Semi-Synthetic',
    source_note = 'client_approved_2026_12_remaining_corrected_oxycodone',
    updated_at = now()
WHERE standard_name = 'Oxycodone';
