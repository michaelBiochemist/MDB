import logging

import requests

from mikeformation.utils import TextFile

logger = logging.getLogger(__name__)


class DyndomProteinHtml(TextFile):
    name = "dyndom_protein_html"

    def make(self) -> str:
        url = "https://dyndom.cmp.uea.ac.uk/dyndom/SubgroupList.do?dyndom=success&id=1c8c7943ccec9db6e44e1db2ebbd6"  # noqa: E501
        r = requests.get(url, verify=False)
        return r.text
