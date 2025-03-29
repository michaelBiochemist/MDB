import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    ArrayType,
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
        name="psc_protein",
        schema=StructType(
            [
                StructField(name="psc_id", dataType=StringType()),
                StructField(name="protein_name", dataType=StringType()),
                StructField(name="free_form_pdbid", dataType=StringType()),
                StructField(name="free_form_chains", dataType=ArrayType(elementType=StringType())),
                StructField(name="bound_form_pdbid", dataType=StringType()),
                StructField(name="bound_form_chains", dataType=ArrayType(elementType=StringType())),
                StructField(name="ligands", dataType=ArrayType(elementType=StringType())),
                StructField(
                    name="count_components_of_motion_coupled_domain",
                    dataType=IntegerType(),
                    metadata={"description": "the number of components of motion for the coupled domain motion"},
                ),
                StructField(
                    name="motion_number_independent_domain",
                    dataType=IntegerType(),
                    metadata={"description": "the number for the independent domain motion"},
                ),
                StructField(
                    name="motion_number_coupled_local",
                    dataType=IntegerType(),
                    metadata={"description": "the number for the coupled local motion"},
                ),
                StructField(
                    name="motion_number_independent_local",
                    dataType=IntegerType(),
                    metadata={"description": "the number for the independent local motion"},
                ),
                StructField(
                    name="count_domains_buyring_ligand_motion",
                    dataType=IntegerType(),
                    metadata={"description": "the number of domains exhibiting the burying ligand motion"},
                ),
                StructField(
                    name="count_domains_ligand_motion_on_protein_surface",
                    dataType=IntegerType(),
                    metadata={
                        "description": "the number of domains with ligand molecules situated on the protein surface."
                    },
                ),
            ]
        ),
    ),
) -> DataFrame:
    url = "https://idp1.force.cs.is.nagoya-u.ac.jp/pscdb/table.html"
    path_downloads: Path = Path("data/html")
    path = path_downloads.joinpath(f"{transform_config.name}.html")
    html_parser = load_html_file(download_html(url, path) if not path.exists() else path)

    table = html_parser.find_all("table")[0]
    rows = list()
    for tr_i, tr in enumerate(table.find_all("tr")):
        # skip headers
        if tr_i == 0:
            continue
        values = list()
        for td_i, td in enumerate(tr.find_all("td")):
            value = td.text.strip()
            if td_i == 0:
                psc_id = value
                values.append(psc_id)
            elif td_i == 1:
                protein_name = value
                values.append(protein_name)
            elif td_i == 2:
                free_form_pdbid = value.split("_")[0]
                free_form_chains = list(value.split("_")[1])
                values.append(free_form_pdbid)
                values.append(free_form_chains)
            elif td_i == 3:
                bound_form_pdbid = value.split("_")[0]
                bound_form_chains = list(value.split("_")[1])
                values.append(bound_form_pdbid)
                values.append(bound_form_chains)
            elif td_i == 4:
                ligands = value.split(",")
                values.append(ligands)
            elif td_i == 5:  # Split classification into 6 columns
                for classification in list(value):
                    values.append(int(classification))
        rows.append(values)

    return spark.createDataFrame(data=rows, schema=transform_config.schema)
