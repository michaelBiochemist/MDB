import argparse
import logging

from mikeformation.etl.transform import transforms
from mikeformation.utils import get_spark, Transform

logger = logging.getLogger(__name__)


def runner(args: argparse.Namespace) -> None:
    spark = get_spark()

    catalog_name = "local"
    schema_name = "mike"

    for transform in transforms:
        t: Transform = transform(spark)
        table_name = t.name
        df = t.df()
        table_id = f"{catalog_name}.{schema_name}.{table_name}"
        logger.info(f"Writing {table_id=}")
        df.write.saveAsTable(table_id, format="parquet", mode="overwrite")
