from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from mikeformation.utils import SparkDataFrame


class CorePolymerEntityEnzymeClassCombined(SparkDataFrame):
    name = "core_polymer_entity_enzyme_class_combined"
    schema = StructType(
        [
            StructField(name="pdbid", dataType=StringType()),
            StructField(name="polymer_entity_id", dataType=StringType()),
            StructField(name="depth", dataType=IntegerType()),
            StructField(name="ec_lineage_id", dataType=StringType()),
            StructField(name="provenance_source", dataType=StringType()),
        ]
    )

    def make(self) -> DataFrame:
        rows = list()
        for row in self.source.load("core_polymer_entity_json"):
            for nested_row in row.get("rcsb_polymer_entity", {}).get("rcsb_enzyme_class_combined", {}):
                rows.append(
                    {
                        "pdbid": row.get("pdbid"),
                        "polymer_entity_id": row.get("polymer_entity_id"),
                        "depth": nested_row.get("depth"),
                        "ec_lineage_id": nested_row.get("ec"),
                        "provenance_source": nested_row.get("provenance_source"),
                    }
                )

        return self.spark.createDataFrame(data=rows)
