import logging

import requests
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
        url = "https://scop.berkeley.edu/downloads/parse/dir.cla.scope.2.08-stable.txt"
        r = requests.get(url, verify=False)
        rows = list()
        for line in r.text.split("\n")[4:]:
            row = dict()
            for column_idx, column_value in enumerate(line.split("\t")):
                row[f"col{column_idx}"] = column_value
            rows.append(row)

        return self.spark.createDataFrame(data=rows)
