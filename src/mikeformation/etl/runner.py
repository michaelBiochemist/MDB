import argparse
import logging
from pathlib import Path

from mikeformation.etl.transform import transforms
from mikeformation.etl.extract import extracts
from mikeformation.utils import get_spark, Transform, ApiFile, HtmlFile

logger = logging.getLogger(__name__)


def runner(args: argparse.Namespace) -> None:
    spark = get_spark()

    catalog_name = "local"
    schema_name = "mike"

    file_lookup: dict[str, ApiFile | HtmlFile] = dict()
    for extract in extracts:
        e: ApiFile | HtmlFile = extract(base_path=Path("data"))
        if not e.exists:
            e.save()
        file_lookup[e.name] = e

    for transform in transforms:
        t: Transform = transform(spark, file_lookup=file_lookup)
        table_name = t.name
        df = t.df()
        table_id = f"{catalog_name}.{schema_name}.{table_name}"
        logger.info(f"Writing {table_id=}")
        df.write.saveAsTable(table_id, format="parquet", mode="overwrite")
