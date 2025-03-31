import logging

import requests

from mikeformation.utils import TextFile

logger = logging.getLogger(__name__)


class ScopeMainFile(TextFile):
    name = "scope_main_file"

    def make(self) -> str:
        url = "https://scop.berkeley.edu/downloads/parse/dir.cla.scope.2.08-stable.txt"
        r = requests.get(url, verify=False)
        return r.text
