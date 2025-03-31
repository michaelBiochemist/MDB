from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from mikeformation.utils import SparkDataFrame


class CorePolymerEntity(SparkDataFrame):
    name = "core_polymer_entity"
    schema = StructType(
        [
            StructField(name="pdbid", dataType=StringType()),
            StructField(name="polymer_entity_id", dataType=StringType()),
            StructField(name="nstd_linkage", dataType=StringType()),
            StructField(name="nstd_monomer", dataType=StringType()),
            StructField(name="pdbx_seq_one_letter_code", dataType=StringType()),
            StructField(name="pdbx_seq_one_letter_code_can", dataType=StringType()),
            StructField(name="pdbx_strand_id", dataType=ArrayType(elementType=StringType())),  # "A,B",
            StructField(name="pdbx_target_identifier", dataType=StringType()),
            StructField(name="rcsb_artifact_monomer_count", dataType=IntegerType()),
            StructField(name="rcsb_conflict_count", dataType=IntegerType()),
            StructField(name="rcsb_deletion_count", dataType=IntegerType()),
            StructField(name="rcsb_entity_polymer_type", dataType=StringType()),
            StructField(name="rcsb_insertion_count", dataType=IntegerType()),
            StructField(name="rcsb_mutation_count", dataType=IntegerType()),
            StructField(name="rcsb_non_std_monomer_count", dataType=IntegerType()),
            StructField(name="rcsb_non_std_monomers", dataType=ArrayType(elementType=StringType())),  # ["MSE"],
            StructField(name="rcsb_sample_sequence_length", dataType=IntegerType()),
            StructField(name="type", dataType=StringType()),
            StructField(name="formula_weight", dataType=DecimalType(38, 5)),
            StructField(name="pdbx_description", dataType=StringType()),
            StructField(name="pdbx_ec", dataType=StringType()),
            StructField(name="pdbx_number_of_molecules", dataType=IntegerType()),
            StructField(name="rcsb_multiple_source_flag", dataType=StringType()),
            StructField(name="rcsb_source_part_count", dataType=IntegerType()),
            StructField(name="rcsb_source_taxonomy_count", dataType=IntegerType()),
            StructField(name="src_method", dataType=StringType()),
        ]
    )

    def make(self) -> DataFrame:
        rows = list()
        for row in self.source.load("core_polymer_entity_json"):
            rows.append(
                {
                    "pdbid": row.get("pdbid"),
                    "polymer_entity_id": row.get("polymer_entity_id"),
                    "nstd_linkage": row.get("entity_poly", {}).get("nstd_linkage"),
                    "nstd_monomer": row.get("entity_poly", {}).get("nstd_monomer"),
                    "pdbx_seq_one_letter_code": row.get("entity_poly", {}).get("pdbx_seq_one_letter_code"),
                    "pdbx_seq_one_letter_code_can": row.get("entity_poly", {}).get("pdbx_seq_one_letter_code_can"),
                    "pdbx_strand_id": row.get("entity_poly", {}).get("pdbx_strand_id").split(","),
                    "pdbx_target_identifier": row.get("entity_poly", {}).get("pdbx_target_identifier"),
                    "rcsb_artifact_monomer_count": row.get("entity_poly", {}).get("rcsb_artifact_monomer_count"),
                    "rcsb_conflict_count": row.get("entity_poly", {}).get("rcsb_conflict_count"),
                    "rcsb_deletion_count": row.get("entity_poly", {}).get("rcsb_deletion_count"),
                    "rcsb_entity_polymer_type": row.get("entity_poly", {}).get("rcsb_entity_polymer_type"),
                    "rcsb_insertion_count": row.get("entity_poly", {}).get("rcsb_insertion_count"),
                    "rcsb_mutation_count": row.get("entity_poly", {}).get("rcsb_mutation_count"),
                    "rcsb_non_std_monomer_count": row.get("entity_poly", {}).get("rcsb_non_std_monomer_count"),
                    "rcsb_non_std_monomers": row.get("entity_poly", {}).get("rcsb_non_std_monomers"),
                    "rcsb_sample_sequence_length": row.get("entity_poly", {}).get("rcsb_sample_sequence_length"),
                    "type": row.get("entity_poly", {}).get("type"),
                    "formula_weight": row.get("rcsb_polymer_entity", {}).get("formula_weight"),
                    "pdbx_description": row.get("rcsb_polymer_entity", {}).get("pdbx_description"),
                    "pdbx_ec": row.get("rcsb_polymer_entity", {}).get("pdbx_ec"),
                    "pdbx_number_of_molecules": row.get("rcsb_polymer_entity", {}).get("pdbx_number_of_molecules"),
                    "rcsb_multiple_source_flag": row.get("rcsb_polymer_entity", {}).get("rcsb_multiple_source_flag"),
                    "rcsb_source_part_count": row.get("rcsb_polymer_entity", {}).get("rcsb_source_part_count"),
                    "rcsb_source_taxonomy_count": row.get("rcsb_polymer_entity", {}).get("rcsb_source_taxonomy_count"),
                    "src_method": row.get("rcsb_polymer_entity", {}).get("src_method"),
                }
            )
        # import pdb; pdb.set_trace()

        return self.spark.createDataFrame(data=rows)
