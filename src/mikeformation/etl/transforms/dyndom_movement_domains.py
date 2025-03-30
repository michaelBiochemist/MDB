import logging
import re

from bs4 import BeautifulSoup
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    DecimalType,
    IntegerType,
    ArrayType,
)

from mikeformation.utils import SparkDataFrame

logger = logging.getLogger(__name__)


class DyndomMovementDomains(SparkDataFrame):
    name = "dyndom_movement_domains"
    schema = StructType(
        [
            StructField(name="ddid", dataType=StringType()),
            StructField(name="domain_id", dataType=IntegerType()),
            StructField(name="domain_size", dataType=IntegerType()),
            StructField(name="backbone_rmsd", dataType=DecimalType(5,2)),
            StructField(name="residues", dataType=ArrayType(elementType=StringType())),
        ]
    )

    def make(self) -> DataFrame:
        pages = self.source.load("dyndom_movement_raw")
        rows = list()
        for page_idx, page in enumerate(pages, 1):
            logger.info(f"Processing page {page_idx} of {len(pages)}...")
            soup = BeautifulSoup(page["html"], features="html.parser")
            section = soup.find(id="domains")
            if section:
                row = dict()
                table = section.find_all("table")[0]
                for tr in table.find_all("tr"):
                    row["ddid"] = page["ddid"]
                    for column_idx, column in enumerate(tr.find_all('td')):
                        value = column.text.strip()
                        if column_idx == 0:
                            row["domain_id"] = int(value)
                        elif column_idx == 1:
                            row["domain_size"] = int(value)
                        elif column_idx == 2:
                            row["backbone_rmsd"] = float(value)
                        elif column_idx == 3:
                            value = value.replace(' ','').replace('\n','').replace('\xa0',',').split(",")
                            row["residues"] = value
                    rows.append(row)
        return self.spark.createDataFrame(data=rows)
