import logging

import requests
from pyspark.sql import functions as F

from mikeformation.utils import JsonFile

logger = logging.getLogger(__name__)


class CorePolymerEntityJson(JsonFile):
    name = "core_polymer_entity_json"

    def make(self) -> dict:
        df_polymer_entity = (
            self.source.load("core_entry")
            .select(
                F.col("pdbid"),
                F.explode(F.col("rcsb_entry_container_identifiers__polymer_entity_ids")).alias("polymer_entity_id"),
            )
            .distinct()
        )

        collection = df_polymer_entity.collect()
        results = list()
        for i, row in enumerate(collection, start=1):
            try:
                logger.info(
                    f"Downloading data for polymer_entity {i} of {len(collection)}: {row.pdbid=},{row.polymer_entity_id=}"  # noqa: E501
                )
                url = f"https://data.rcsb.org/rest/v1/core/polymer_entity/{row.pdbid}/{row.polymer_entity_id}"
                r = requests.get(url)
                result = r.json()
                result["pdbid"] = row.pdbid
                result["polymer_entity_id"] = row.polymer_entity_id
                results.append(result)
            except Exception as e:
                raise e

        return results
