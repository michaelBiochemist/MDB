import logging

import requests

from mikeformation.utils import HtmlFile

logger = logging.getLogger(__name__)


class ScopeMainFile(HtmlFile):
    name = "scope_main_file"
    url = "https://scop.berkeley.edu/downloads/parse/dir.cla.scope.2.08-stable.txt"
