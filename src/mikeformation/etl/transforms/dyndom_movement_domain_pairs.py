import logging

from bs4 import BeautifulSoup
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from mikeformation.utils import SparkDataFrame

logger = logging.getLogger(__name__)


class DynDomMovementDomainPairs(SparkDataFrame):
    name = "dyndom_movement_domain_pairs"
    schema = StructType(
        [
            StructField("ddid", dataType=StringType()),
            StructField("fixed_domain", dataType=IntegerType()),
            StructField("moving_domain", dataType=IntegerType()),
            StructField("rotation_angle", dataType=DecimalType(10, 2)),
            StructField("translation", dataType=DecimalType(10, 2)),
            StructField("closure", dataType=DecimalType(10, 2)),
            StructField("bending_residues", dataType=ArrayType(elementType=StringType())),
        ]
    )

    def make(self) -> DataFrame:
        pages = self.source.load("dyndom_movement_raw")
        rows = list()
        for page_idx, page in enumerate(pages, 1):
            logger.info(f"Processing page {page_idx} of {len(pages)}...")
            soup = BeautifulSoup(page["html"], features="html.parser")
            section = soup.find(id="domainpairs")
            if section:
                transposed_row = dict()
                transposed_row["ddid"] = page["ddid"]
                for tr in section.find_all("table")[0].find_all("tr"):
                    if not len(tr.find_all("td")) == 2:
                        # This is for the link at the bottom of the table. And not all tables have this!
                        continue
                    td_key, td_value = tr.find_all("td")

                    delimiter = "HTML_BREAK_DELIMITER"
                    for line_break in td_key.findAll("br"):
                        line_break.replaceWith(delimiter)
                    for line_break in td_value.findAll("br"):
                        line_break.replaceWith(delimiter)

                    key = td_key.text.split(delimiter)[0].strip()
                    value = td_value.text.strip()

                    key = "_".join(key.lower().split(" "))
                    if key in ("fixed_domain", "moving_domain"):
                        transposed_row[key] = int(value)
                    elif key in ("rotation_angle", "translation", "closure"):
                        transposed_row[key] = float(value)
                    elif key == "bending_residues":
                        transposed_row[key] = [
                            v.strip() for v in value.replace("\n", " ").replace(" ", "").split(delimiter) if v
                        ]

                rows.append(transposed_row)

        return self.spark.createDataFrame(data=rows)
