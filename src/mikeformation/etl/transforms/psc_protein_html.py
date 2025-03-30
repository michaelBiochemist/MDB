import logging

from mikeformation.utils import HtmlFile

logger = logging.getLogger(__name__)


class PscProteinHtml(HtmlFile):
    name = "psc_protein_html"
    url = "https://idp1.force.cs.is.nagoya-u.ac.jp/pscdb/table.html"  # noqa: E501
