import logging

import requests

from mikeformation.utils import JsonFile

logger = logging.getLogger(__name__)


class CoreEntryJson(JsonFile):
    name = "core_entry_json"

    def make(self) -> list | dict:
        psc_protein = self.source.load("psc_protein")
        psc_protein.createOrReplaceTempView("df_psc_protein")
        df_pdb_codes = self.spark.sql(
            """
            SELECT DISTINCT pdb_code FROM (
                SELECT free_form_pdbid AS pdb_code FROM df_psc_protein
                UNION ALL
                SELECT bound_form_pdbid AS pdb_code FROM df_psc_protein
            )
            """
        )
        pdb_codes = [row.pdb_code for row in df_pdb_codes.collect()]
        results = list()
        for i, pdb_code in enumerate(pdb_codes, start=1):
            try:
                logger.info(f"Downloading data for pdb_code {i} of {len(pdb_codes)}: {pdb_code}")
                url = f"https://data.rcsb.org/rest/v1/core/entry/{pdb_code}"  # noqa: E501
                r = requests.get(url, verify=False)
                results.append(r.json())
            except Exception as e:
                raise e

        return results
