from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import StringType, StructField, StructType

from mikeformation.utils import SparkDataFrame


class PscProteinClassification(SparkDataFrame):
    name = "psc_protein_classification"
    schema = StructType(
        [
            StructField(name="psc_prefix", dataType=StringType()),
            StructField(name="classification", dataType=StringType()),
        ]
    )

    def make(self):
        return self.spark.createDataFrame(
            data=[
                ("CL", "Coupled Local"),
                ("CD", "Coupled Domain"),
                ("ID", "Independent Domain"),
                ("IL", "Independent Local"),
                ("B.", "Burying Ligand"),
                ("N.", "No Significant"),
                ("O.", "Other"),
            ],
            schema=self.schema,
        )
