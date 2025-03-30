import logging

from mikeformation.utils import ApiFile

logger = logging.getLogger(__name__)


class CoreEntry(ApiFile):
    name = "core_entry"
    url = "https://data.rcsb.org/rest/v1/core/entry/"  # noqa: E501