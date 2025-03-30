import logging

import requests

from mikeformation.utils import JsonFile

logger = logging.getLogger(__name__)


class CoreEntryJson(JsonFile):
    name = "core_entry_json"

    def make(self) -> dict:
        psc_protein = self.spark.read.table("local.mike.psc_protein")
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
        for pdb_code in pdb_codes:
            url = f"https://data.rcsb.org/rest/v1/core/entry/{pdb_code}"  # noqa: E501
            r = requests.get(url, verify=False)
            results.append(r.json)
        return results
