import logging

from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from mikeformation.utils import SparkDataFrame

logger = logging.getLogger(__name__)


class UniprotComplexQuery(SparkDataFrame):
    name = "uniprot_complex_query"
    schema = StructType(
        [
            StructField(name="uniprot_id", dataType=StringType()),
            StructField(name="total_count", dataType=IntegerType()),
            StructField(
                name="result_set",
                dataType=ArrayType(elementType=MapType(keyType=StringType(), valueType=DecimalType(38, 16))),
            ),
        ]
    )

    def make(self) -> DataFrame:
        rows = list()
        for row in self.source.load("uniprot_complex_query_raw"):
            rows.append(
                {
                    "uniprot_id": row["uniprot_id"],
                    "total_count": row["total_count"],
                    "result_set": [{d["identifier"]: d["score"]} for d in row["result_set"]],
                }
            )
        return self.spark.createDataFrame(data=rows)
