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


class CoreEntry(SparkDataFrame):
    name = "core_entry"
    schema = StructType(
        [
            StructField("pdbid", dataType=StringType()),
            StructField(name="rcsb_entry_info__assembly_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__branched_entity_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__cis_peptide_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_atom_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_deuterated_water_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_hydrogen_atom_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_model_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_modeled_polymer_monomer_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_nonpolymer_entity_instance_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_polymer_entity_instance_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_polymer_monomer_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_solvent_atom_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__deposited_unmodeled_polymer_monomer_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__diffrn_radiation_wavelength_maximum", dataType=DecimalType(38, 2)),
            StructField(name="rcsb_entry_info__diffrn_radiation_wavelength_minimum", dataType=DecimalType(38, 2)),
            StructField(name="rcsb_entry_info__disulfide_bond_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__entity_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__experimental_method", dataType=StringType()),
            StructField(name="rcsb_entry_info__experimental_method_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__inter_mol_covalent_bond_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__inter_mol_metalic_bond_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__molecular_weight", dataType=DecimalType(38, 2)),
            StructField(name="rcsb_entry_info__na_polymer_entity_types", dataType=StringType()),
            StructField(name="rcsb_entry_info__nonpolymer_entity_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__nonpolymer_molecular_weight_maximum", dataType=DecimalType(38, 2)),
            StructField(name="rcsb_entry_info__nonpolymer_molecular_weight_minimum", dataType=DecimalType(38, 2)),
            StructField(name="rcsb_entry_info__polymer_composition", dataType=StringType()),
            StructField(name="rcsb_entry_info__polymer_entity_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__polymer_entity_count_dna", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__polymer_entity_count_rna", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__polymer_entity_count_nucleic_acid", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__polymer_entity_count_nucleic_acid_hybrid", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__polymer_entity_count_protein", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__polymer_entity_taxonomy_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__polymer_molecular_weight_maximum", dataType=DecimalType(38, 2)),
            StructField(name="rcsb_entry_info__polymer_molecular_weight_minimum", dataType=DecimalType(38, 2)),
            StructField(name="rcsb_entry_info__polymer_monomer_count_maximum", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__polymer_monomer_count_minimum", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__selected_polymer_entity_types", dataType=StringType()),
            StructField(name="rcsb_entry_info__solvent_entity_count", dataType=IntegerType()),
            StructField(name="rcsb_entry_info__structure_determination_methodology", dataType=StringType()),
            StructField(name="rcsb_entry_info__structure_determination_methodology_priority", dataType=IntegerType()),
            StructField(
                name="rcsb_entry_container_identifiers__polymer_entity_ids",
                dataType=ArrayType(elementType=IntegerType()),
            ),
        ]
    )

    def make(self) -> DataFrame:
        return self.spark.createDataFrame(
            data=[
                {
                    "pdbid": item.get("entry", {}).get("id"),
                    "rcsb_entry_info__assembly_count": item.get("rcsb_entry_info", {}).get("assembly_count"),
                    "rcsb_entry_info__branched_entity_count": item.get("rcsb_entry_info", {}).get(
                        "branched_entity_count"
                    ),
                    "rcsb_entry_info__cis_peptide_count": item.get("rcsb_entry_info", {}).get("cis_peptide_count"),
                    "rcsb_entry_info__deposited_atom_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_atom_count"
                    ),
                    "rcsb_entry_info__deposited_deuterated_water_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_deuterated_water_count"
                    ),
                    "rcsb_entry_info__deposited_hydrogen_atom_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_hydrogen_atom_count"
                    ),
                    "rcsb_entry_info__deposited_model_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_model_count"
                    ),
                    "rcsb_entry_info__deposited_modeled_polymer_monomer_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_modeled_polymer_monomer_count"
                    ),
                    "rcsb_entry_info__deposited_nonpolymer_entity_instance_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_nonpolymer_entity_instance_count"
                    ),
                    "rcsb_entry_info__deposited_polymer_entity_instance_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_polymer_entity_instance_count"
                    ),
                    "rcsb_entry_info__deposited_polymer_monomer_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_polymer_monomer_count"
                    ),
                    "rcsb_entry_info__deposited_solvent_atom_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_solvent_atom_count"
                    ),
                    "rcsb_entry_info__deposited_unmodeled_polymer_monomer_count": item.get("rcsb_entry_info", {}).get(
                        "deposited_unmodeled_polymer_monomer_count"
                    ),
                    "rcsb_entry_info__diffrn_radiation_wavelength_maximum": item.get("rcsb_entry_info", {}).get(
                        "diffrn_radiation_wavelength_maximum"
                    ),
                    "rcsb_entry_info__diffrn_radiation_wavelength_minimum": item.get("rcsb_entry_info", {}).get(
                        "diffrn_radiation_wavelength_minimum"
                    ),
                    "rcsb_entry_info__disulfide_bond_count": item.get("rcsb_entry_info", {}).get(
                        "disulfide_bond_count"
                    ),
                    "rcsb_entry_info__entity_count": item.get("rcsb_entry_info", {}).get("entity_count"),
                    "rcsb_entry_info__experimental_method": item.get("rcsb_entry_info", {}).get("experimental_method"),
                    "rcsb_entry_info__experimental_method_count": item.get("rcsb_entry_info", {}).get(
                        "experimental_method_count"
                    ),
                    "rcsb_entry_info__inter_mol_covalent_bond_count": item.get("rcsb_entry_info", {}).get(
                        "inter_mol_covalent_bond_count"
                    ),
                    "rcsb_entry_info__inter_mol_metalic_bond_count": item.get("rcsb_entry_info", {}).get(
                        "inter_mol_metalic_bond_count"
                    ),
                    "rcsb_entry_info__molecular_weight": item.get("rcsb_entry_info", {}).get("molecular_weight"),
                    "rcsb_entry_info__na_polymer_entity_types": item.get("rcsb_entry_info", {}).get(
                        "na_polymer_entity_types"
                    ),
                    "rcsb_entry_info__nonpolymer_entity_count": item.get("rcsb_entry_info", {}).get(
                        "nonpolymer_entity_count"
                    ),
                    "rcsb_entry_info__nonpolymer_molecular_weight_maximum": item.get("rcsb_entry_info", {}).get(
                        "nonpolymer_molecular_weight_maximum"
                    ),
                    "rcsb_entry_info__nonpolymer_molecular_weight_minimum": item.get("rcsb_entry_info", {}).get(
                        "nonpolymer_molecular_weight_minimum"
                    ),
                    "rcsb_entry_info__polymer_composition": item.get("rcsb_entry_info", {}).get("polymer_composition"),
                    "rcsb_entry_info__polymer_entity_count": item.get("rcsb_entry_info", {}).get(
                        "polymer_entity_count"
                    ),
                    "rcsb_entry_info__polymer_entity_count_dna": item.get("rcsb_entry_info", {}).get(
                        "polymer_entity_count_dna"
                    ),
                    "rcsb_entry_info__polymer_entity_count_rna": item.get("rcsb_entry_info", {}).get(
                        "polymer_entity_count_rna"
                    ),
                    "rcsb_entry_info__polymer_entity_count_nucleic_acid": item.get("rcsb_entry_info", {}).get(
                        "polymer_entity_count_nucleic_acid"
                    ),
                    "rcsb_entry_info__polymer_entity_count_nucleic_acid_hybrid": item.get("rcsb_entry_info", {}).get(
                        "polymer_entity_count_nucleic_acid_hybrid"
                    ),
                    "rcsb_entry_info__polymer_entity_count_protein": item.get("rcsb_entry_info", {}).get(
                        "polymer_entity_count_protein"
                    ),
                    "rcsb_entry_info__polymer_entity_taxonomy_count": item.get("rcsb_entry_info", {}).get(
                        "polymer_entity_taxonomy_count"
                    ),
                    "rcsb_entry_info__polymer_molecular_weight_maximum": item.get("rcsb_entry_info", {}).get(
                        "polymer_molecular_weight_maximum"
                    ),
                    "rcsb_entry_info__polymer_molecular_weight_minimum": item.get("rcsb_entry_info", {}).get(
                        "polymer_molecular_weight_minimum"
                    ),
                    "rcsb_entry_info__polymer_monomer_count_maximum": item.get("rcsb_entry_info", {}).get(
                        "polymer_monomer_count_maximum"
                    ),
                    "rcsb_entry_info__polymer_monomer_count_minimum": item.get("rcsb_entry_info", {}).get(
                        "polymer_monomer_count_minimum"
                    ),
                    "rcsb_entry_info__selected_polymer_entity_types": item.get("rcsb_entry_info", {}).get(
                        "selected_polymer_entity_types"
                    ),
                    "rcsb_entry_info__solvent_entity_count": item.get("rcsb_entry_info", {}).get(
                        "solvent_entity_count"
                    ),
                    "rcsb_entry_info__structure_determination_methodology": item.get("rcsb_entry_info", {}).get(
                        "structure_determination_methodology"
                    ),
                    "rcsb_entry_info__structure_determination_methodology_priority": item.get(
                        "rcsb_entry_info", {}
                    ).get("structure_determination_methodology_priority"),
                    "rcsb_entry_container_identifiers__polymer_entity_ids": item.get(
                        "rcsb_entry_container_identifiers", {}
                    ).get("polymer_entity_ids"),
                }
                for item in self.source.load("core_entry_json")
                if item.get("entry", {}).get("id") is not None
            ]
        )
