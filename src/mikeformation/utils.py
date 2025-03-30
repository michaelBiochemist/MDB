import importlib
import re
import inspect
import json
import logging
import os
import pkgutil
from pathlib import Path
from typing import Any, Iterable

import requests
from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import StructType
from pyspark.sql import functions as F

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

def get_subclasses(parent_class, *, target_path: str, target_package: str) -> list:
    """
    Retrieves a list of all subclasses of parent_class within a target directory/package.
    Useful for recursively generating a list of Transforms from a folder.

    Args:
        parent_class (cls): Parent class, the children of which will be found and returned.
        target_path (str): Path to search (absolute)
        target_package (str): Path to search (relative), in package notation (folder.sub.sub)
    Returns:
        class_list (list[cls]): List of all child classes in path and package.
    """
    subclasses = set()
    for (_, module_name, is_package) in pkgutil.iter_modules([target_path]):
        if is_package:
            subclasses = subclasses.union(
                get_subclasses(
                    parent_class=parent_class,
                    target_path=os.path.join(target_path, module_name),
                    target_package=target_package + "." + module_name,
                )
            )
        else:
            module = importlib.import_module(target_package + "." + module_name)
            for attribute_name in dir(module):
                attribute = getattr(module, attribute_name)
                if (
                    inspect.isclass(attribute)
                    and issubclass(attribute, parent_class)
                    and not attribute.__module__ == parent_class.__module__
                ):
                    subclasses.add(attribute)

    return list(subclasses)

def check_duplicate_names_in_class_list(class_list: Iterable):
    def_set = set()
    dups = set(
        [
            c.name
            for c in class_list
            if c.name in def_set
            or (def_set.add(c.name))
            or False
        ]
    )
    if dups:
        for dup in dups:
            raise ImportError(
                "Transform '{dup}' is defined in more than one class:\n{c}".format(
                    dup=dup,
                    c="\n".join([str(c) for c in class_list if c.name == dup])
                )
            )
    return class_list

class Source:
    def __init__(self, source_map: dict[str, "Transform"]):
        self.source_map = source_map

    def load(self, source_name: str, /) -> Any:
        if source_name not in self.source_map:
            raise FileNotFoundError(f"Object '{source_name}' not found!")
        return self.source_map[source_name].load()

class Transform:
    name: str

    def __init__(self, spark: SparkSession, source: Source):
        self.spark = spark
        self.source = source

        if self.name is None:
            raise NotImplementedError("name is required")

    @property
    def exists(self) -> bool:
        raise NotImplementedError()

    def make(self) -> Any:
        raise NotImplementedError()

    def save(self) -> None:
        raise NotImplementedError()

    def load(self) -> Any:
        raise NotImplementedError()

    @classmethod
    def __code__(cls, recursive: bool = False) -> str:
        """
        Returns a string of the code that generates the current class.
        If recursive=True, also include code of all parent classes down
        the MRO (method resolution order).
        """
        if recursive:
            return "\n\n".join(
                [
                    inspect.getsource(m)
                    for m in inspect.getmro(cls)
                    if not m.__name__ == "object"
                ]
            )
        return inspect.getsource(cls)

    @classmethod
    def depends_on(cls, recursive: bool = False) -> list[str]:
        depencencies: set[str] = set()
        code = cls.__code__(recursive)
        refs = re.findall(r"self[\n\s\t]*?\.source[\n\s\t]*?\.load\((.*?)\)", code)
        for ref in refs:
            ref_stripped = ref.strip("\"' ")  # The space is needed
            depencencies.add(ref_stripped)
        return sorted(list(depencencies))


class HtmlFile(Transform):
    name: str
    url: str

    def __init__(self, spark: SparkSession,source: Source, base_path: Path):
        super().__init__(spark=spark, source=source)

        self.base_path = Path(base_path) if not isinstance(base_path, Path) else base_path

        if self.url is None:
            raise NotImplementedError("url is required")

    @property
    def path(self) -> Path:
        return self.base_path.joinpath("html").joinpath(f"{self.name}.html")

    @property
    def exists(self) -> bool:
        return self.path.exists()

    def make(self) -> str:
        r = requests.get(self.url, verify=False)
        return r.text

    def save(self) -> None:
        logger.info(f"Saving file {self.name}")
        data = self.make()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w") as f:
            f.write(data)

    def load(self) -> str:
        logger.info(f"Loading file {self.name}")
        with open(self.path) as f:
            return f.read()


class JsonFile(Transform):

    def __init__(self, spark: SparkSession, source: Source, base_path: Path):
        super().__init__(spark=spark, source=source)

        self.base_path = Path(base_path) if not isinstance(base_path, Path) else base_path

    @property
    def path(self) -> Path:
        return self.base_path.joinpath("json").joinpath(f"{self.name}.json")

    @property
    def exists(self) -> bool:
        return self.path.exists()

    def save(self) -> None:
        logger.info(f"Saving file {self.name}")
        data = self.make()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w") as f:
            json.dump(data, f, indent=4, default=str)

    def load(self) -> dict:
        logger.info(f"Loading file {self.name}")
        with open(self.path) as f:
            return json.load(f)


class SparkDataFrame(Transform):
    schema: StructType

    def __init__(
        self,
        source: Source,
        spark: SparkSession,
        catalog_name: str,
        schema_name: str,
    ):
        super().__init__(spark=spark, source=source)
        self.catalog_name = catalog_name
        self.schema_name = schema_name

        if self.schema is None:
            raise NotImplementedError("schema is required")

    @property
    def table_id(self) -> str:
        return f"{self.catalog_name}.{self.schema_name}.{self.name}"

    def make(self) -> DataFrame:
        raise NotImplementedError()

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
        df = self.make().select([F.col(c.name).cast(c.dataType) for c in self.schema])
        df.write.saveAsTable(self.table_id, format="parquet", mode="overwrite")

    def load(self) -> DataFrame:
        logger.info(f"Loading table {self.table_id}")
        return self.spark.read.table(self.table_id)
