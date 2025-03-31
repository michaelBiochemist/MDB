import json
import logging

import requests
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from mikeformation.utils import SparkDataFrame

logger = logging.getLogger(__name__)


class UniprotComplexQuery(SparkDataFrame):
    name = "uniprot_complex_query"
    schema = StructType(
        [
            StructField(name="uniprot_id", dataType=StringType()),
            StructField(name="total_count", dataType=IntegerType()),
            StructField(
                name="result_set",
                dataType=ArrayType(elementType=MapType(keyType=StringType(), valueType=DecimalType(38, 16))),
            ),
        ]
    )

    def make(self) -> DataFrame:
        df_uniprot = self.source.load("core_polymer_entity_uniprot").select("uniprot_id").distinct()
        rows = list()
        collection = df_uniprot.collect()
        for i, row in enumerate(collection, start=1):
            logger.info(f"Querying Search API for uniprot_id {i} of {len(collection)}: {row.uniprot_id}")
            payload = {
                "query": {
                    "type": "group",
                    "logical_operator": "and",
                    "nodes": [
                        {
                            "type": "terminal",
                            "service": "full_text",
                            "parameters": {"value": row.uniprot_id},
                        },
                        {
                            "type": "terminal",
                            "service": "text",
                            "parameters": {
                                "attribute": "rcsb_entry_info.polymer_entity_count_protein",
                                "operator": "greater",
                                "value": 1,
                            },
                        },
                        {
                            "type": "terminal",
                            "service": "text",
                            "parameters": {
                                "attribute": "rcsb_entry_info.polymer_entity_count",
                                "operator": "greater",
                                "value": 1,
                            },
                        },
                    ],
                },
                "return_type": "entry",
                "request_options": {
                    "return_all_hits": False,
                    "paginate": {"start": 0, "rows": 10},
                },
            }

            base_url = "https://search.rcsb.org/rcsbsearch/v2/query"
            query_params = requests.utils.quote(json.dumps(payload))
            result = requests.get(base_url + f"?json={query_params}")
            if not result.text:
                continue
            result_json = result.json()
            rows.append(
                {
                    "uniprot_id": row.uniprot_id,
                    "total_count": result_json["total_count"],
                    "result_set": [{d["identifier"]: d["score"]} for d in result_json["result_set"]],
                }
            )
        return self.spark.createDataFrame(data=rows)
