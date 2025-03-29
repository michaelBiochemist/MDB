import logging
from dataclasses import dataclass
from pathlib import Path

from bs4 import BeautifulSoup
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def get_spark() -> SparkSession:
    return SparkSession.builder.appName("Save Mike's Ass").getOrCreate()


@dataclass
class DataSource:
    name: str
    url: str
    path_root = Path("data")

    def __post_init__(self):
        self.path_root.mkdir(exist_ok=True, parents=True)

    @property
    def path(self) -> Path:
        return self.path_root.joinpath(f"{self.name}.html")

    @property
    def html(self) -> BeautifulSoup:
        with open(self.path) as f:
            html = f.read()
        return BeautifulSoup(html, features="html.parser")
