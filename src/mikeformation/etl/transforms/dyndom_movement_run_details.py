import logging
import re

from bs4 import BeautifulSoup
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from mikeformation.utils import SparkDataFrame

logger = logging.getLogger(__name__)


class DynDomMovementRunDetails(SparkDataFrame):
    name = "dyndom_movement_run_details"
    schema = StructType(
        [
            StructField("ddid", dataType=StringType()),
            StructField("name", dataType=StringType()),
            StructField("conformer_1_pdbid", dataType=StringType()),
            StructField("conformer_1_chain", dataType=StringType()),
            StructField("conformer_2_pdbid", dataType=StringType()),
            StructField("conformer_2_chain", dataType=StringType()),
            StructField("window_length", dataType=IntegerType()),
            StructField("minimum_ratio", dataType=DecimalType(10, 9)),
            StructField("minimum_domain_size", dataType=IntegerType()),
        ]
    )

    def make(self) -> DataFrame:
        pages = self.source.load("dyndom_movement_raw")
        rows = list()
        for page_idx, page in enumerate(pages, 1):
            logger.info(f"Processing page {page_idx} of {len(pages)}...")
            soup = BeautifulSoup(page["html"], features="html.parser")
            section = soup.find(id="runDetails")
            if section:
                transposed_row = dict()
                transposed_row["ddid"] = page["ddid"]
                for tr in section.find_all("table")[0].find_all("tr"):
                    td_key, td_value = tr.find_all("td")
                    key = td_key.text.strip()
                    value = td_value.text.strip()
                    if "Conformer 1" in td_key.text:
                        value = value.replace("\n", "").replace(" ", "")
                        pdbid = re.findall(r"([a-z0-9]+)\(\w\)", value)
                        chain = re.findall(r"[a-z0-9]+\((\w)\)", value)
                        transposed_row["conformer_1_pdbid"] = None if not pdbid else pdbid[0]
                        transposed_row["conformer_1_chain"] = None if not chain else chain[0]
                    elif "Conformer 2" in td_key.text:
                        value = value.replace("\n", "").replace(" ", "")
                        pdbid = re.findall(r"([a-z0-9]+)\(\w\)", value)
                        chain = re.findall(r"[a-z0-9]+\((\w)\)", value)
                        transposed_row["conformer_2_pdbid"] = None if not pdbid else pdbid[0]
                        transposed_row["conformer_2_chain"] = None if not chain else chain[0]
                    else:
                        key = "_".join(key.lower().split(" "))
                        if key in ("window_length", "minimum_domain_size"):
                            value = int(value)
                        elif key == "minimum_ratio":
                            value = float(value)
                        transposed_row[key] = value
                rows.append(transposed_row)

        return self.spark.createDataFrame(data=rows)
