import logging
from dataclasses import dataclass, field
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


class HtmlFile:
    name: str
    url: str

    def __init__(self, base_path: Path):
        self.base_path = Path(base_path) if not isinstance(base_path, Path) else base_path

        if self.name is None:
            raise NotImplementedError("name is required")
        if self.url is None:
            raise NotImplementedError("url is required")

    @property
    def path(self) -> Path:
        return self.base_path.joinpath(f"{self.name}.html")

    def download(self) -> Path:
        r = requests.get(self.url, verify=False)
        html = r.text
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w") as f:
            f.write(html)
        return self.path

    @property
    def exists(self) -> bool:
        return self.path.exists()

    @property
    def html(self) -> BeautifulSoup:
        with open(self.path) as f:
            html = f.read()
        return BeautifulSoup(html, features="html.parser")


class Transform:
    name: str
    schema: StructType

    def __init__(self, spark: SparkSession, file_lookup: dict = dict()):
        self.spark = spark
        self.file_lookup = file_lookup

        if self.name is None:
            raise NotImplementedError("name is required")
        if self.schema is None:
            raise NotImplementedError("schema is required")

    def df(self) -> DataFrame:
        raise NotImplementedError()
