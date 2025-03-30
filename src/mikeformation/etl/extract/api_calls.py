import logging

import requests

from mikeformation.utils import ApiFile

logger = logging.getLogger(__name__)


class CoreEntry(ApiFile):
    name = "core_entry"

    def make(self) -> dict:
        url = "https://data.rcsb.org/rest/v1/core/entry/"  # noqa: E501
        r = requests.get(self.url, verify=False)
        return r.json
