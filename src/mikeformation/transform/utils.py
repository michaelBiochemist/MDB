import logging
from dataclasses import dataclass
from pathlib import Path

import requests
from bs4 import BeautifulSoup
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

logger = logging.getLogger(__name__)


def get_spark(app_name: str = "mikeformation") -> SparkSession:
    # catalog_name = "unity"
    return (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        # .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.1,io.unitycatalog:unitycatalog-spark_2.12:0.2.0")  # noqa: E501
        # .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        # .config("spark.sql.catalog.spark_catalog", "io.unitycatalog.spark.UCSingleCatalog")
        # .config(f"spark.sql.catalog.{catalog_name}", "io.unitycatalog.spark.UCSingleCatalog")
        # .config(f"spark.sql.catalog.{catalog_name}.uri", "http://localhost:8080")
        # .config(f"spark.sql.catalog.{catalog_name}.token", "")
        # .config("spark.sql.defaultCatalog", catalog_name)
        .config("spark.sql.shuffle.partitions", 1)
        .getOrCreate()
    )


def download_html(url: str, path: Path) -> Path:
    r = requests.get(url, verify=False)
    html = r.text
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        f.write(html)
    return path


def load_html_file(html_file: Path) -> BeautifulSoup:
    with open(html_file) as f:
        html = f.read()
    return BeautifulSoup(html, features="html.parser")


@dataclass
class TransformConfig:
    name: str
    schema: StructType
