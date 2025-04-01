from mikeformation.utils import get_spark

spark = get_spark()

# 1578 Records in Dyndom_Protin, 2035 in dyndom protein to movement, 2021 accessible movements
# 14 movements shown are no longer there

# 839 total rows in psc_protein
sql = """
-- SHOW TABLES IN mike
-- select * from local.mike.core_polymer_entity_ec_lineage
select * from mike.dyndom_protein_to_movement;
"""

"""#dp2m.protein_name , dp2m.protein_name,dp2m.family_id .. count(1)
SELECT count(1)
FROM dyndom_protein_to_movement dp2m
JOIN dyndom_protein dp on ARRAY_JOIN(SLICE(SPLIT(dp2m.family_id,"_"),1,2),"_")=dp.family_id
JOIN dyndom_movement_domain_pairs dmdp on dp2m.ddid = dmdp.ddid
"""

spark.sql('USE mike;')
# 142 with "OR" overlap
# 54 with "AND" overlap (both dp2m conformers IN psc file)
# 23 total overlap (dp2m.1=psc.1 and dp2m.2=psc.2 OR dp2m.2=psc.1 and dp2m.1=psc.2)
# Meaning the others with "AND" overlap mean that dp2m both conformers from same pdid and are matching to the same psc form
"""
SELECT
    dp2m.ddid,
    psc.psc_id,
    UPPER(dp2m.conformer_1_pdbid),dp2m.conformer_1_chain dp2m_chain_1,
    UPPER(dp2m.conformer_2_pdbid),dp2m.conformer_2_chain dp2m_chain_2,
    UPPER(psc.free_form_pdbid), psc.free_form_chains,
    UPPER(psc.bound_form_pdbid), psc.bound_form_chains
    , dmdp.closure, dmdp.rotation_angle, dmdp.rotation_angle, dmdp.translation
    , psc.count_components_of_motion_coupled_domain as 'PSC Domain count(DC): coupled'
    , psc.motion_number_independent_domain as 'DC independent'
    , psc.motion_number_coupled_local as 'DC: Coupled Local'
    , psc.motion_number_independent_local count_domains_buyring_ligand_motion as 'DC: burying ligand'
    , psc.count_domains_ligand_motion_on_protein_surface as 'DC: surface ligand'
FROM dyndom_protein_to_movement dp2m
JOIN psc_protein psc ON
    LOWER(dp2m.conformer_1_pdbid) = LOWER(psc.free_form_pdbid)
        AND LOWER(dp2m.conformer_1_pdbid) = LOWER(psc.bound_form_pdbid)
    OR LOWER(dp2m.conformer_2_pdbid) = LOWER(psc.free_form_pdbid)
        AND LOWER(dp2m.conformer_1_pdbid) = LOWER(psc.bound_form_pdbid)
    JOIN dyndom_movement_domain_pairs dmdp on dp2m.ddid = dmdp.ddid
ORDER by psc.psc_id, dp2m.ddid;
"""

'''
old criteria:
    LOWER(dp2m.conformer_1_pdbid) IN (LOWER(psc.free_form_pdbid),LOWER(psc.bound_form_pdbid))
    OR LOWER(dp2m.conformer_2_pdbid) IN (LOWER(psc.free_form_pdbid),LOWER(psc.bound_form_pdbid))
'''

spark.sql(sql).show(truncate=False)
# spark.sql(sql).show(truncate=False, n=1)
# spark.sql(sql).show(truncate=False, vertical=True, n=1)
