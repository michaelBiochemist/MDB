import argparse
import graphlib
import logging
from pathlib import Path

from mikeformation.etl.transforms import transforms
from mikeformation.utils import (
    TextFile,
    JsonFile,
    Source,
    SparkDataFrame,
    get_spark,
)

logger = logging.getLogger(__name__)


def runner(args: argparse.Namespace) -> None:
    spark = get_spark()

    transform_lookup = {t.name: t for t in transforms}
    instantiated_transform_lookup = dict()
    dependency_lookup = {t.name: t.depends_on() for t in transforms}
    topological_sorter = graphlib.TopologicalSorter(dependency_lookup)

    for transform_name in topological_sorter.static_order():
        logger.info("-" * 10 + f"Running {transform_name}...")
        transform = transform_lookup[transform_name]
        source_map = dict()
        for dependency in dependency_lookup[transform_name]:
            source_map[dependency] = instantiated_transform_lookup[dependency]

        if issubclass(transform, SparkDataFrame):
            instantiated_transform: SparkDataFrame = transform(
                spark=spark,
                source=Source(source_map),
                catalog_name="local",
                schema_name="mike",
            )
        elif issubclass(transform, (TextFile, JsonFile)):
            instantiated_transform: TextFile | JsonFile = transform(
                spark=spark,
                source=Source(source_map),
                base_path=Path("data"),
            )
        instantiated_transform_lookup[transform_name] = instantiated_transform

        if instantiated_transform.exists:
            logger.info(f"{instantiated_transform.name} already exists!")
        else:
            instantiated_transform.save()
