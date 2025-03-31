import logging

import requests

from mikeformation.utils import TextFile

logger = logging.getLogger(__name__)


class PscProteinHtml(TextFile):
    name = "psc_protein_html"

    def make(self) -> str:
        url = "https://idp1.force.cs.is.nagoya-u.ac.jp/pscdb/table.html"  # noqa: E501
        r = requests.get(url, verify=False)
        return r.text
