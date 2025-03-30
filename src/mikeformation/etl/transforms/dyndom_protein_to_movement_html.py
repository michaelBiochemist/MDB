import logging

from mikeformation.utils import HtmlFile

logger = logging.getLogger(__name__)


class DymDomProteinToMovementHtml(HtmlFile):
    name = "dyndom_protein_to_movement_html"
    url = "https://dyndom.cmp.uea.ac.uk/dyndom/browse.do?type=NR&id=20b948a5f20258fb376c386f02534"  # noqa: E501
