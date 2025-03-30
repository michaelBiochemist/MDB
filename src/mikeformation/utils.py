import logging
import json
from pathlib import Path
from typing import Any, Literal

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
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
        .config("spark.sql.catalog.spark_catalog.type", "hive")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "data/warehouse")
        .config("spark.sql.defaultCatalog", "local")
        .config("spark.sql.shuffle.partitions", 1)
        .config("spark.driver.extraJavaOptions", "-Dderby.stream.error.file=/tmp")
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

class UrlFile:
    name: str

    def __init__(self, base_path: Path):
        self.base_path = Path(base_path) if not isinstance(base_path, Path) else base_path

        if self.name is None:
            raise NotImplementedError("name is required")

    @property
    def path(self) -> Path:
        raise NotImplementedError()

    @property
    def exists(self) -> bool:
        return self.path.exists()

    def make(self) -> Any:
        raise NotImplementedError()

    def save(self) -> None:
        raise NotImplementedError()

    def load(self) -> Any:
        raise NotImplementedError()


class ApiFile(UrlFile):

    def __init__(self, base_path: Path):
        super().__init__(base_path=base_path)

    @property
    def path(self) -> Path:
        return self.base_path.joinpath("json").joinpath(f"{self.name}.json")

    def make(self) -> Any:
        raise NotImplementedError()

    def save(self) -> None:
        logger.info(f"Saving file {self.name}")
        data = self.make()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w") as f:
            json.dump(data, f)

    def load(self) -> dict:
        logger.info(f"Loading file {self.name}")
        with open(self.path) as f:
            return json.load(f)


class HtmlFile(UrlFile):
    name: str
    url: str

    def __init__(self, base_path: Path):
        super().__init__(base_path=base_path)

        if self.url is None:
            raise NotImplementedError("url is required")

    @property
    def path(self) -> Path:
        return self.base_path.joinpath("html").joinpath(f"{self.name}.html")

    def make(self) -> str:
        r = requests.get(self.url, verify=False)
        return r.text

    def save(self) -> None:
        logger.info(f"Saving file {self.name}")
        data = self.make()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w") as f:
            f.write(data)

    def load(self) -> BeautifulSoup:
        logger.info(f"Loading file {self.name}")
        with open(self.path) as f:
            return BeautifulSoup(f.read(), features="html.parser")



class Transform:
    name: str
    schema: StructType

    def __init__(
            self,
            spark: SparkSession,
            catalog_name: str,
            schema_name: str,
            file_lookup: dict = dict(),
        ):
        self.spark = spark
        self.catalog_name = catalog_name
        self.schema_name = schema_name
        self.file_lookup = file_lookup

        if self.name is None:
            raise NotImplementedError("name is required")
        if self.schema is None:
            raise NotImplementedError("schema is required")

    def make(self) -> DataFrame:
        raise NotImplementedError()

    @property
    def table_id(self) -> str:
        return f"{self.catalog_name}.{self.schema_name}.{self.name}"

    @property
    def exists(self) -> bool:
        try:
            for t in self.spark.catalog.listTables(dbName=self.schema_name, pattern=self.name):
                if t.name == self.name:
                    return True
        except:
            return False

    def save(self) -> None:
        logger.info(f"Saving table {self.table_id}")
        df = self.make()
        df.write.saveAsTable(self.table_id, format="parquet", mode="overwrite")

    def load(self) -> BeautifulSoup:
        logger.info(f"Loading table {self.table_id}")
        self.spark.read.table(self.table_id)