import argparse
import inspect
import logging

from mikeformation.transform.tables import transforms
from mikeformation.transform.utils import get_spark

logger = logging.getLogger(__name__)


def main(args: argparse.Namespace) -> None:
    spark = get_spark()

    catalog_name = "local"
    schema_name = "mikeformation"

    for transform in transforms:
        table_name = inspect.signature(transform).parameters["transform_config"].default.name
        table_id = f"{catalog_name}.{schema_name}.{table_name}"
        df = transform(spark=spark)
        logger.info(f"Writing {table_id=}")
        df.write.saveAsTable(table_id, format="parquet", mode="overwrite")
