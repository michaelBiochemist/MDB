import logging
import re

from bs4 import BeautifulSoup
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

from mikeformation.utils import SparkDataFrame

logger = logging.getLogger(__name__)


class DyndomProteinToMovement(SparkDataFrame):
    name = "dyndom_protein_to_movement"
    schema = StructType(
        [
            StructField(name="protein_name", dataType=StringType()),
            StructField(name="conformer_1_pdbid", dataType=StringType()),
            StructField(name="conformer_1_chain", dataType=StringType()),
            StructField(name="conformer_2_pdbid", dataType=StringType()),
            StructField(name="conformer_2_chain", dataType=StringType()),
            StructField(name="family_id", dataType=StringType()),
            StructField(name="family_url", dataType=StringType()),
            StructField(name="movement_url", dataType=StringType()),
            StructField(name="ddid", dataType=StringType()),
        ]
    )

    def make(self) -> DataFrame:
        html = self.source.load("dyndom_protein_to_movement_html")
        html_parser = BeautifulSoup(html, features="html.parser")

        table = html_parser.find_all("table")[1]
        data = list()
        for tr_i, tr in enumerate(table.find_all("tr")):
            # skip headers
            if tr_i == 0:
                continue
            values = list()
            for td_i, td in enumerate(tr.find_all("td")):
                # print(f"{tr_i=},{td_i=},{td=}")
                value = td.text.replace("\n", "").replace("\t", "").replace(" ", "").strip()
                if td_i == 0:
                    protein_name = value
                    values.append(protein_name)
                elif td_i == 1:

                    delimiter = "HTML_BREAK_DELIMITER"
                    for line_break in td.findAll("br"):
                        line_break.replaceWith(delimiter)
                    value_1, value_2 = td.text.split(delimiter)

                    value_1_stripped = value_1.replace("\n", "").replace("\t", "").replace(" ", "").strip()
                    value_2_stripped = value_2.replace("\n", "").replace("\t", "").replace(" ", "").strip()

                    conformer_1_pdbid = re.findall(r"([0-9a-z]+)\(\w\)", value_1_stripped)
                    conformer_2_pdbid = re.findall(r"([0-9a-z]+)\(\w\)", value_2_stripped)

                    conformer_1_chain = re.findall(r"[0-9a-z]+\((\w)\)", value_1_stripped)
                    conformer_2_chain = re.findall(r"[0-9a-z]+\((\w)\)", value_2_stripped)

                    values.append(None if not conformer_1_pdbid else conformer_1_pdbid[0])
                    values.append(None if not conformer_1_chain else conformer_1_chain[0])
                    values.append(None if not conformer_2_pdbid else conformer_2_pdbid[0])
                    values.append(None if not conformer_2_chain else conformer_2_chain[0])
                elif td_i == 2:
                    family_id = value
                    family_url = td.find_all("a")
                    values.append(family_id)
                    values.append(None if not family_url else family_url[0].get("href"))
                elif td_i == 3:
                    movement_urls = td.find_all("a")
                    if movement_urls:
                        movement_url = movement_urls[0].get("href")
                        values.append(movement_url)

                        params = movement_url.split("?")[1].split("&")
                        ddid = [p for p in params if p.startswith("ddid=")]
                        if ddid:
                            values.append(ddid[0].split("=")[1])
                        else:
                            values.append(None)
                    else:
                        values.append(None)
                        values.append(None)
            data.append(values)

        return self.spark.createDataFrame(data=data, schema=self.schema)
