import argparse
import inspect
import logging

from mikeformation.transform.tables import transforms
from mikeformation.transform.utils import get_spark

logger = logging.getLogger(__name__)


def main(args: argparse.Namespace) -> None:
    spark = get_spark()

    for transform in transforms:
        table_name = inspect.signature(transform).parameters["transform_config"].default.name
        df = transform(spark=spark)
        df.write.option("overwrite", True).option("overwriteSchema", True).parquet(f"data/parquet/{table_name}")
