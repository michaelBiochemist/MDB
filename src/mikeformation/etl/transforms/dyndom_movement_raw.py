import logging

import requests

from mikeformation.utils import JsonFile

logger = logging.getLogger(__name__)


class DymDomMovementRaw(JsonFile):
    name = "dyndom_movement_raw"

    def make(self) -> list | dict:
        base_url = "https://dyndom.cmp.uea.ac.uk"
        df = self.source.load("dyndom_protein_to_movement").select("movement_url", "ddid")

        results = []
        collection = df.collect()
        total_urls = len(collection)
        for i, row in enumerate(collection, start=1):
            logger.info(f"Downloading data for dyndom movement {i} of {total_urls}")
            r = requests.get(f"{base_url}{row.movement_url}", verify=False)
            results.append({"ddid": row.ddid, "movement_url": row.movement_url, "html": r.text})
        return results
