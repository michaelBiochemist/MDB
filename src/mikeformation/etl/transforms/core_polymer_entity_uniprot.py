from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import StringType, StructField, StructType

from mikeformation.utils import SparkDataFrame


class CorePolymerEntityUniprot(SparkDataFrame):
    name = "core_polymer_entity_uniprot"
    schema = StructType(
        [
            StructField(name="pdbid", dataType=StringType()),
            StructField(name="polymer_entity_id", dataType=StringType()),
            StructField(name="uniprot_id", dataType=StringType()),
        ]
    )

    def make(self) -> DataFrame:
        rows = list()
        for row in self.source.load("core_polymer_entity_json"):
            for value in row.get("rcsb_polymer_entity_container_identifiers", {}).get("uniprot_ids", []):
                rows.append(
                    {
                        "pdbid": row.get("pdbid"),
                        "polymer_entity_id": row.get("polymer_entity_id"),
                        "uniprot_id": value,
                    }
                )

        return self.spark.createDataFrame(data=rows)
