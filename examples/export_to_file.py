from mikeformation.utils import get_spark

spark = get_spark()

sql = """
select * from local.mike.core_polymer_entity_ec_lineage
"""

spark.sql(sql).repartition(1).write.mode("overwrite").csv("core_polymer_entity_ec_lineage", header=True)
