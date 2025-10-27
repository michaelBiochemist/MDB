

SELECT 'DynDom' as 'Database', count(1) as 'Distinct Entries Taken'
FROM dyndom_protein
UNION SELECT 'PSCDB', count(1) from psc_protein
UNION SELECT 'PDB',count(1) from core_entry
UNION SELECT 'SCOPe',count(1) from scope_main;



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


-- Get the Complexes
SELECT count(DISTINCT ucq.uniprot_id)
from uniprot_complex_query ucq
JOIN core_polymer_entity_uniprot cpu on ucq.uniprot_id=cpu.uniprot_id
JOIN psc_protein psc on cpu.pdbid in (upper(psc.free_form_pdbid),upper(psc.bound_form_pdbid))
order by total_count desc
limit 15;


   SELECT
       psc.psc_id,
       COUNT(1) AS domains,
       UPPER(MIN(sm.col1)) AS PDBID,
       min(ppc.classification) Classification,
       MIN(psc.protein_name) AS protein_name
   FROM psc_protein psc
   JOIN scope_main sm ON UPPER(psc.free_form_pdbid) = UPPER(sm.col1)
   JOIN psc_protein_classification ppc on left(psc.psc_id,2)=ppc.psc_prefix
   GROUP BY psc.psc_id
   ORDER BY domains desc,pdbid
   LIMIT 10;
