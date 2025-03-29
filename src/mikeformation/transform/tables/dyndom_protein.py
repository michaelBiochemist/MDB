import logging
import re
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from mikeformation.transform.utils import TransformConfig, download_html, load_html_file

logger = logging.getLogger(__name__)


def transform(
    spark: SparkSession,
    transform_config: TransformConfig = TransformConfig(
        name="dyndom_protein",
        schema=StructType(
            [
                StructField(name="family_id", dataType=StringType()),
                StructField(name="family_url", dataType=StringType()),
                StructField(name="protein_name", dataType=StringType()),
                StructField(name="pdbid", dataType=StringType()),
                StructField(name="first_chain", dataType=StringType()),
                StructField(name="count_chains", dataType=IntegerType()),
                StructField(name="count_clusters", dataType=IntegerType()),
                StructField(name="count_movements", dataType=IntegerType()),
            ]
        ),
    ),
) -> DataFrame:
    url: str = "https://dyndom.cmp.uea.ac.uk/dyndom/SubgroupList.do?dyndom=success&id=1c8c7943ccec9db6e44e1db2ebbd6"
    path_downloads: Path = Path("data/html")
    path = path_downloads.joinpath(f"{transform_config.name}.html")
    html_parser = load_html_file(download_html(url, path) if not path.exists() else path)

    table = html_parser.find_all("table")[1].find_all("table")[0]
    data = list()
    for i, row in enumerate(table.find_all("tr")):
        # Skip headers
        if i == 0:
            continue
        values = list()
        for td_i, td in enumerate(row.find_all("td")):
            value = td.text.replace(" ", "").replace("\n", "")
            # Split family_id into family_id and family_rul
            if td_i == 0:
                family_id = value
                family_url = td.find_all("a")
                values.append(family_id)
                values.append(None if not family_url else family_url[0].get("href"))
            if td_i == 1:
                protein_name = value
                values.append(protein_name)
            # Split first_chain into pdbid and first_chain
            elif td_i == 2:
                pdbid = re.findall(r"(.*)\(\w+\)", value)
                first_chain = re.findall(r".*\((\w+)\)", value)
                values.append(None if not pdbid else pdbid[0])
                values.append(None if not first_chain else first_chain[0])
            elif td_i == 3:
                count_chains = value
                values.append(int(count_chains))
            elif td_i == 4:
                count_clusters = value
                values.append(int(count_clusters))
            elif td_i == 5:
                count_movements = value
                values.append(int(count_movements))
        data.append(values)

    return spark.createDataFrame(data=data, schema=transform_config.schema)
