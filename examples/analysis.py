from mikeformation.utils import get_spark

spark = get_spark()

sql = """
-- SHOW TABLES IN mike
-- select * from local.mike.core_polymer_entity_ec_lineage
select * from mike.dyndom_protein_to_movement;
"""

spark.sql(sql).show(truncate=False)
# spark.sql(sql).show(truncate=False, n=1)
# spark.sql(sql).show(truncate=False, vertical=True, n=1)
