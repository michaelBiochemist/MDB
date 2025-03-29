import logging
import re
from dataclasses import dataclass

from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from mikeformation.utils import DataSource, get_spark

logger = logging.getLogger(__name__)


@dataclass
class MikeDB:

    @property
    def df_psc_protein(self) -> DataFrame:
        data_source = DataSource(
            name="psc_protein",
            url="https://idp1.force.cs.is.nagoya-u.ac.jp/pscdb/table.html",
        )
        html_parser = data_source.html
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

        spark = get_spark()
        df = spark.createDataFrame(
            data=rows,
            schema=StructType(
                [
                    StructField(
                        name="psc_id",
                        dataType=StringType(),
                    ),
                    StructField(
                        name="protein_name",
                        dataType=StringType(),
                    ),
                    StructField(
                        name="free_form_pdbid",
                        dataType=StringType(),
                    ),
                    StructField(
                        name="free_form_chains",
                        dataType=ArrayType(elementType=StringType()),
                    ),
                    StructField(
                        name="bound_form_pdbid",
                        dataType=StringType(),
                    ),
                    StructField(
                        name="bound_form_chains",
                        dataType=ArrayType(elementType=StringType()),
                    ),
                    StructField(
                        name="ligands",
                        dataType=ArrayType(elementType=StringType()),
                    ),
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
                            "description": "the number of domains with ligand molecules situated on the protein surface."  # noqa: E501
                        },
                    ),
                ]
            ),
        )

        return df

    @property
    def df_dyndom_protein(self) -> DataFrame:
        data_source = DataSource(
            name="dyndom_protein",
            url="https://dyndom.cmp.uea.ac.uk/dyndom/SubgroupList.do?dyndom=success&id=1c8c7943ccec9db6e44e1db2ebbd6",
        )
        html_parser = data_source.html
        table = html_parser.find_all("table")[1].find_all("table")[0]

        # headers = list()
        rows = list()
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
            rows.append(values)

        spark = get_spark()
        df = spark.createDataFrame(
            data=rows,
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
        )

        return df

    @property
    def df_dyndom_protein_to_movement(self) -> DataFrame:
        data_source = DataSource(
            name="dyndom_protein_to_movement",
            url="https://dyndom.cmp.uea.ac.uk/dyndom/browse.do?type=NR&id=20b948a5f20258fb376c386f02534",
        )
        html_parser = data_source.html
        table = html_parser.find_all("table")[1]

        rows = list()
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
                    movement_url = td.find_all("a")
                    values.append(None if not movement_url else movement_url[0].get("href"))
            rows.append(values)

        spark = get_spark()
        df = spark.createDataFrame(
            data=rows,
            schema=StructType(
                [
                    StructField(name="protein_name", dataType=StringType()),
                    StructField(name="conformer_1_pdbid", dataType=StringType()),
                    StructField(name="conformer_1_chain", dataType=StringType()),
                    StructField(name="conformer_2_pdbid", dataType=StringType()),
                    StructField(name="conformer_2_chain", dataType=StringType()),
                    StructField(name="family_id", dataType=StringType()),
                    StructField(name="family_url", dataType=StringType()),
                    StructField(name="movement_url", dataType=StringType()),
                ]
            ),
        )

        return df
