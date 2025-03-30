import argparse
import logging
from pathlib import Path

from mikeformation.etl.transform import transforms
from mikeformation.etl.extract import extracts
from mikeformation.utils import get_spark, Transform, ApiFile, HtmlFile

logger = logging.getLogger(__name__)


def runner(args: argparse.Namespace) -> None:
    spark = get_spark()



    file_lookup: dict[str, ApiFile | HtmlFile] = dict()
    for extract in extracts:
        e: ApiFile | HtmlFile = extract(base_path=Path("data"))
        if e.exists:
            logger.info(f"{e.name} already exists!")
        else:
            e.save()
        file_lookup[e.name] = e

    for transform in transforms:
        t: Transform = transform(
            spark=spark,
            catalog_name="local",
            schema_name="mike",
            file_lookup=file_lookup,
        )
        if t.exists:
            logger.info(f"{t.table_id} already exists!")
        else:
            t.save()
