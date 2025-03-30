import argparse
import logging
from pathlib import Path
import graphlib

from mikeformation.etl.transforms import transforms
from mikeformation.utils import HtmlFile, JsonFile, SparkDataFrame, get_spark, Source

logger = logging.getLogger(__name__)


def runner(args: argparse.Namespace) -> None:
    spark = get_spark()
    transform_lookup = {t.name: t for t in transforms}
    source = Source(transform_lookup)
    graph = {t.name: t.depends_on() for t in transforms}
    ts = graphlib.TopologicalSorter(graph)
    for transform_name in ts.static_order():
        transform = transform_lookup[transform_name]
        if isinstance(transform, SparkDataFrame):
            t: SparkDataFrame = transform(
                source=source,
                spark=spark,
                catalog_name="local",
                schema_name="mike",
            )
        elif isinstance(transform, (HtmlFile, JsonFile)):
            t: HtmlFile | JsonFile = transform(
                source=source,
                base_path=Path("data")
            )

        if t.exists:
            logger.info(f"{t.table_id} already exists!")
        else:
            t.save()
