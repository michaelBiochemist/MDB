import logging
from dataclasses import dataclass
from pathlib import Path

import requests
from bs4 import BeautifulSoup
from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import StructType

logger = logging.getLogger(__name__)


def get_spark(app_name: str = "mikeformation") -> SparkSession:
    return (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        # built in
        # .config("spark.sql.warehouse.dir", "data/warehouse")
        # Unity Catalog
        # .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.1,io.unitycatalog:unitycatalog-spark_2.12:0.2.0")  # noqa: E501
        # .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        # .config("spark.sql.catalog.spark_catalog", "io.unitycatalog.spark.UCSingleCatalog")
        # .config(f"spark.sql.catalog.<catalog>", "io.unitycatalog.spark.UCSingleCatalog")
        # .config(f"spark.sql.catalog.<catalog>.uri", "http://localhost:8080")
        # .config(f"spark.sql.catalog.<catalog>.token", "")
        # .config("spark.sql.defaultCatalog", "<catalog>")
        # Iceberg
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
        .config("spark.sql.catalog.spark_catalog.type", "hive")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "data/warehouse")
        .config("spark.sql.defaultCatalog", "local")
        # Spark Configurations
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


class Transform:
    name: str
    schema: StructType

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def df(self) -> DataFrame:
        raise NotImplementedError()
