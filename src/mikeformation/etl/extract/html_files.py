import logging

from mikeformation.utils import HtmlFile

logger = logging.getLogger(__name__)


class DymDomProteinToMovement(HtmlFile):
    name = "dyndom_protein_to_movement"
    url = "https://dyndom.cmp.uea.ac.uk/dyndom/browse.do?type=NR&id=20b948a5f20258fb376c386f02534"  # noqa: E501


class DyndomProtein(HtmlFile):
    name = "dyndom_protein"
    url = "https://dyndom.cmp.uea.ac.uk/dyndom/SubgroupList.do?dyndom=success&id=1c8c7943ccec9db6e44e1db2ebbd6"  # noqa: E501


class PscProtein(HtmlFile):
    name = "psc_protein"
    url = "https://idp1.force.cs.is.nagoya-u.ac.jp/pscdb/table.html"  # noqa: E501
