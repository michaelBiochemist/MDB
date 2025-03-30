import argparse
import logging
from pathlib import Path

from mikeformation.etl.transforms import transforms
from mikeformation.utils import JsonFile, HtmlFile, SparkDataFrame, get_spark

logger = logging.getLogger(__name__)


def runner(args: argparse.Namespace) -> None:
    spark = get_spark()

    # figure out dependencies


    for transform in transforms:
        if isinstance(transform, SparkDataFrame):
            t: SparkDataFrame = transform(
                spark=spark,
                catalog_name="local",
                schema_name="mike",
            )
        elif isinstance(transform, (HtmlFile, JsonFile)):
             t: HtmlFile | JsonFile  = transform(base_path=Path("data"))

        if t.exists:
            logger.info(f"{t.table_id} already exists!")
        else:
            t.save()
