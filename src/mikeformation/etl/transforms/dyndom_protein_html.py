import logging

from mikeformation.utils import HtmlFile

logger = logging.getLogger(__name__)


class DyndomProteinHtml(HtmlFile):
    name = "dyndom_protein_html"
    url = "https://dyndom.cmp.uea.ac.uk/dyndom/SubgroupList.do?dyndom=success&id=1c8c7943ccec9db6e44e1db2ebbd6"  # noqa: E501
