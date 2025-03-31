import logging

import requests

from mikeformation.utils import TextFile

logger = logging.getLogger(__name__)


class DymDomProteinToMovementHtml(TextFile):
    name = "dyndom_protein_to_movement_html"

    def make(self) -> str:
        url = "https://dyndom.cmp.uea.ac.uk/dyndom/browse.do?type=NR&id=20b948a5f20258fb376c386f02534"  # noqa: E501
        r = requests.get(url, verify=False)
        return r.text
