from mikeformation.utils import get_spark
from pyspark.sql.functions import array_join

spark = get_spark()

spark.sql('use local.mike;').show();

dyndom_pscdb_merge_sql = """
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
"""

dyndom_psc_IL_sql = """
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
	(LOWER(dp2m.conformer_1_pdbid) in (LOWER(psc.free_form_pdbid), LOWER(psc.bound_form_pdbid))
	OR LOWER(dp2m.conformer_2_pdbid) in (LOWER(psc.free_form_pdbid), LOWER(psc.bound_form_pdbid)))
	AND psc.psc_id like 'IL%'
    JOIN dyndom_movement_domain_pairs dmdp on dp2m.ddid = dmdp.ddid
;
"""
sql_psc_domains = """
SELECT
    psc.psc_id,
    COUNT(1) AS domains,
    UPPER(MIN(sm.col1)) AS PDBID,
    CASE
        WHEN LEFT(psc.psc_id, 2) = 'CL' THEN 'Coupled Local'
        WHEN LEFT(psc.psc_id, 2) = 'CD' THEN 'Coupled Domain'
        WHEN LEFT(psc.psc_id, 2) = 'ID' THEN 'Independent Domain'
        WHEN LEFT(psc.psc_id, 2) = 'IL' THEN 'Independent Local'
        WHEN LEFT(psc.psc_id, 2) = 'B.' THEN 'Burying Ligand'
        WHEN LEFT(psc.psc_id, 2) = 'N.' THEN 'No Significant'
        WHEN LEFT(psc.psc_id, 2) = 'O.' THEN 'No Significant'
        ELSE 'Needs classification'
    END AS classification,
    MIN(psc.protein_name) AS protein_name
FROM psc_protein psc
JOIN scope_main sm ON UPPER(psc.free_form_pdbid) = UPPER(sm.col1)
GROUP BY psc.psc_id
ORDER BY domains desc,pdbid
LIMIT 10;
"""

def query_to_pipe(named_query, output_file):
    spark.sql(named_query).repartition(1).write.mode("overwrite").csv(output_file, header=True, sep='|')

#query_to_pipe(sql,'DynDom_PSCDB_comparison.csv')
query_to_pipe(sql_psc_domains,'psc_domain_counts.csv')

'''
df = spark.sql(sql)
df = df.withColumn("free_form_chains", array_join(df["free_form_chains"], ", "))
df = df.withColumn("bound_form_chains", array_join(df["bound_form_chains"], ", "))
df.repartition(1).write.mode("overwrite").csv('output.csv',header=True,sep='|')
'''
