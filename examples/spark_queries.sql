from mikeformation.utils import get_spark

spark = get_spark()

# 1578 Records in Dyndom_Protin, 2035 in dyndom protein to movement, 2021 accessible movements
# 14 movements shown are no longer there

# 839 total rows in psc_protein
-- SHOW TABLES IN mike
--DESCRIBE TABLE
-- select * from local.mike.core_polymer_entity_ec_lineage
select * from mike.dyndom_protein_to_movement;

SELECT count(1)
FROM dyndom_protein_to_movement dp2m
JOIN dyndom_protein dp on ARRAY_JOIN(SLICE(SPLIT(dp2m.family_id,"_"),1,2),"_")=dp.family_id
JOIN dyndom_movement_domain_pairs dmdp on dp2m.ddid = dmdp.ddid


# 142 with "OR" overlap
# 54 with "AND" overlap (both dp2m conformers IN psc file)
# 23 total overlap (dp2m.1=psc.1 and dp2m.2=psc.2 OR dp2m.2=psc.1 and dp2m.1=psc.2)
# Meaning the others with "AND" overlap mean that dp2m both conformers from same pdid and are matching to the same psc form

-- Grabs and merges Dyndom with PSCDB where both have the same
SELECT
    dp2m.ddid,
    psc.psc_id,
    UPPER(dp2m.conformer_1_pdbid),dp2m.conformer_1_chain dp2m_chain_1,
    UPPER(dp2m.conformer_2_pdbid),dp2m.conformer_2_chain dp2m_chain_2,
    UPPER(psc.free_form_pdbid), psc.free_form_chains,
    UPPER(psc.bound_form_pdbid), psc.bound_form_chains
    , dmdp.closure, dmdp.rotation_angle, dmdp.translation
    , psc.count_components_of_motion_coupled_domain as `PSC Domain count(DC): coupled`
    , psc.motion_number_independent_domain as `DC independent`
    , psc.motion_number_coupled_local as `DC: Coupled Local`
    , psc.motion_number_independent_local as `DC: Independent Local`
    ,psc.count_domains_buyring_ligand_motion as `DC: burying ligand`
    , psc.count_domains_ligand_motion_on_protein_surface as `DC: surface ligand`
FROM dyndom_protein_to_movement dp2m
JOIN psc_protein psc ON
    LOWER(dp2m.conformer_1_pdbid) = LOWER(psc.free_form_pdbid)
        AND LOWER(dp2m.conformer_1_pdbid) = LOWER(psc.bound_form_pdbid)
    OR LOWER(dp2m.conformer_2_pdbid) = LOWER(psc.free_form_pdbid)
        AND LOWER(dp2m.conformer_1_pdbid) = LOWER(psc.bound_form_pdbid)
    JOIN dyndom_movement_domain_pairs dmdp on dp2m.ddid = dmdp.ddid
ORDER by psc.psc_id, dp2m.ddid;

SELECT
    dp2m.ddid,
    psc.psc_id,
    UPPER(dp2m.conformer_1_pdbid),dp2m.conformer_1_chain dp2m_chain_1,
    UPPER(dp2m.conformer_2_pdbid),dp2m.conformer_2_chain dp2m_chain_2,
    UPPER(psc.free_form_pdbid), psc.free_form_chains,
    UPPER(psc.bound_form_pdbid), psc.bound_form_chains
FROM dyndom_protein_to_movement dp2m
JOIN psc_protein psc ON
	(LOWER(dp2m.conformer_1_pdbid) in (LOWER(psc.free_form_pdbid), LOWER(psc.bound_form_pdbid))
	OR LOWER(dp2m.conformer_2_pdbid) in (LOWER(psc.free_form_pdbid), LOWER(psc.bound_form_pdbid)))
	AND psc.psc_id like 'IL%'


SELECT
	ce.pdbid,poly.polymer_entity_id, pu.uniprot_id,
	poly.rcsb_sample_sequence_length,
	poly.rcsb_non_std_monomer_count,
	poly.pdbx_ec,
	poly.pdbx_number_of_molecules
from core_entry ce
JOIN core_polymer_entity poly on ce.pdbid=poly.pdbid
LEFT JOIN core_polymer_entity_uniprot pu on ce.pdbid=pu.pdbid
	AND poly.polymer_entity_id=pu.polymer_entity_id
JOIN dyndom_protein dp on UPPER(ce.pdbid) = UPPER(dp.pdbid)
WHERE ce.polymer_entity_count>1
ORDER by ce.pdbid



-- Check PDB coverage for a given dataset
SELECT
	count(1),
	sum(case when ce.pdbid is NULL then 0 else 1 end) has_core_entry
from dyndom_protein_to_movement dd2m
LEFT JOIN core_entry ce
	ON upper(dd2m.conformer_2_pdbid)=UPPER(ce.pdbid)

-- Most PDB entries made it for pscdb
-- DYNDOM has terrible PDB coverage right now.

select
	dp.family_id,  min(dp.count_chains)
	 , count(1) domains
	, min(dp.protein_name)
from dyndom_protein dp
JOIN scope_main sm on upper(dp.pdbid)=upper(sm.col1)
group by (dp.family_id)


select
	psc.psc_id
	 , count(1) domains
	, UPPER(min(sm.col1)) PDBID
	, psc.psc_id
	, min(psc.protein_name) prot_name
from psc_protein psc
JOIN scope_main sm on upper(psc.free_form_pdbid)=upper(sm.col1)
group by psc.psc_id
order by domains;

select
        psc.psc_id
         , count(1) domains
        , UPPER(min(sm.col1)) PDBID
        , case when left(psc.psc_id,2)='CL' then 'Coupled Local'
        else when left(psc.psc_id,2)='CD' then 'Coupled Domain'
        else when left(psc.psc_id,2)='ID' then 'Independent Domain'
        else when left(psc.psc_id,2)='IL' then 'Independent Local'
        else when left(psc.psc_id,2)='B.' then 'Burying Ligand'
        else when left(psc.psc_id,2)='N.' then 'No Significant'
        else when left(psc.psc_id,2)='O.' then 'No Significant'
        else 'Needs classification' as classification
        , min(psc.protein_name) prot_name
from psc_protein psc
JOIN scope_main sm on upper(psc.free_form_pdbid)=upper(sm.col1)
group by psc.psc_id
order by domains;


SELECT
pdbid,
polymer_entity_id,
nstd_linkage,
nstd_monomer,
len(pdbx_seq_one_letter_code),
pdbx_strand_id,
pdbx_target_identifier,
rcsb_artifact_monomer_count,
rcsb_conflict_count,
rcsb_deletion_count,
rcsb_entity_polymer_type,
rcsb_insertion_count,
rcsb_mutation_count,
rcsb_non_std_monomer_count,
rcsb_non_std_monomers,
rcsb_sample_sequence_length,
type,
formula_weight,
pdbx_description,
pdbx_ec,
pdbx_number_of_molecules,
rcsb_multiple_source_flag,
rcsb_source_part_count,
rcsb_source_taxonomy_count,
src_method
from core_polymer_entity limit 10;
