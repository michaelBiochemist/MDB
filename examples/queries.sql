-- Check for duplicates
SELECT protein_name as 'PSCDB duplicates:',count(1)
FROM psc_protein
GROUP BY protein_name
HAVING COUNT(1) > 1

SELECT protein_name as 'DYNDOM duplicates:', count(1)
FROM dyndom_protein
GROUP BY protein_name
HAVING COUNT(1) > 1

-- Just to observe database overlap
SELECT *
FROM dyndom_protein dp
JOIN dyndom_protein_to_movement dp2m
    ON dp.Family_ID = dp2m.Family_ID
JOIN psc_protein psc
    ON (psc.free_form_pdbid,psc.bound_form_pdbid) IN (dp2m.conformer_1_pdbid, dp2m.conformer_1_pdbid)
    OR dp.protein_name=psc.protein_name
-- Note to later add and JOIN on EC number