import logging

from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

from mikeformation.utils import SparkDataFrame

logger = logging.getLogger(__name__)


class ScopeMain(SparkDataFrame):
    name = "scope_main"
    schema = StructType(
        [
            StructField("col0", dataType=StringType()),
            StructField("col1", dataType=StringType()),
            StructField("col2", dataType=StringType()),
            StructField("col3", dataType=StringType()),
            StructField("col4", dataType=StringType()),
            StructField("col5", dataType=StringType()),
        ]
    )

    def make(self) -> DataFrame:
        data = self.source.load("scope_main_file")
        rows = list()
        for line in data.split("\n")[4:-1]:
            row = dict()
            for column_idx, column_value in enumerate(line.split("\t")):
                row[f"col{column_idx}"] = column_value
            rows.append(row)

        return self.spark.createDataFrame(data=rows)
