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
            StructField(name="assembly_count", dataType=IntegerType()),
            StructField(name="branched_entity_count", dataType=IntegerType()),
            StructField(name="cis_peptide_count", dataType=IntegerType()),
            StructField(name="deposited_atom_count", dataType=IntegerType()),
            StructField(name="deposited_deuterated_water_count", dataType=IntegerType()),
            StructField(name="deposited_hydrogen_atom_count", dataType=IntegerType()),
            StructField(name="deposited_model_count", dataType=IntegerType()),
            StructField(name="deposited_modeled_polymer_monomer_count", dataType=IntegerType()),
            StructField(name="deposited_nonpolymer_entity_instance_count", dataType=IntegerType()),
            StructField(name="deposited_polymer_entity_instance_count", dataType=IntegerType()),
            StructField(name="deposited_polymer_monomer_count", dataType=IntegerType()),
            StructField(name="deposited_solvent_atom_count", dataType=IntegerType()),
            StructField(name="deposited_unmodeled_polymer_monomer_count", dataType=IntegerType()),
            StructField(name="diffrn_radiation_wavelength_maximum", dataType=DecimalType(38, 2)),
            StructField(name="diffrn_radiation_wavelength_minimum", dataType=DecimalType(38, 2)),
            StructField(name="disulfide_bond_count", dataType=IntegerType()),
            StructField(name="entity_count", dataType=IntegerType()),
            StructField(name="experimental_method", dataType=StringType()),
            StructField(name="experimental_method_count", dataType=IntegerType()),
            StructField(name="inter_mol_covalent_bond_count", dataType=IntegerType()),
            StructField(name="inter_mol_metalic_bond_count", dataType=IntegerType()),
            StructField(name="molecular_weight", dataType=DecimalType(38, 2)),
            StructField(name="na_polymer_entity_types", dataType=StringType()),
            StructField(name="nonpolymer_entity_count", dataType=IntegerType()),
            StructField(name="nonpolymer_molecular_weight_maximum", dataType=DecimalType(38, 2)),
            StructField(name="nonpolymer_molecular_weight_minimum", dataType=DecimalType(38, 2)),
            StructField(name="polymer_composition", dataType=StringType()),
            StructField(name="polymer_entity_count", dataType=IntegerType()),
            StructField(name="polymer_entity_count_dna", dataType=IntegerType()),
            StructField(name="polymer_entity_count_rna", dataType=IntegerType()),
            StructField(name="polymer_entity_count_nucleic_acid", dataType=IntegerType()),
            StructField(name="polymer_entity_count_nucleic_acid_hybrid", dataType=IntegerType()),
            StructField(name="polymer_entity_count_protein", dataType=IntegerType()),
            StructField(name="polymer_entity_taxonomy_count", dataType=IntegerType()),
            StructField(name="polymer_molecular_weight_maximum", dataType=DecimalType(38, 2)),
            StructField(name="polymer_molecular_weight_minimum", dataType=DecimalType(38, 2)),
            StructField(name="polymer_monomer_count_maximum", dataType=IntegerType()),
            StructField(name="polymer_monomer_count_minimum", dataType=IntegerType()),
            StructField(name="selected_polymer_entity_types", dataType=StringType()),
            StructField(name="solvent_entity_count", dataType=IntegerType()),
            StructField(name="structure_determination_methodology", dataType=StringType()),
            StructField(name="structure_determination_methodology_priority", dataType=IntegerType()),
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
                    "assembly_count": item.get("rcsb_entry_info", {}).get("assembly_count"),
                    "branched_entity_count": item.get("rcsb_entry_info", {}).get("branched_entity_count"),
                    "cis_peptide_count": item.get("rcsb_entry_info", {}).get("cis_peptide_count"),
                    "deposited_atom_count": item.get("rcsb_entry_info", {}).get("deposited_atom_count"),
                    "deposited_deuterated_water_count": item.get("rcsb_entry_info", {}).get("deposited_deuterated_water_count"),
                    "deposited_hydrogen_atom_count": item.get("rcsb_entry_info", {}).get("deposited_hydrogen_atom_count"),
                    "deposited_model_count": item.get("rcsb_entry_info", {}).get("deposited_model_count"),
                    "deposited_modeled_polymer_monomer_count": item.get("rcsb_entry_info", {}).get("deposited_modeled_polymer_monomer_count"),
                    "deposited_nonpolymer_entity_instance_count": item.get("rcsb_entry_info", {}).get("deposited_nonpolymer_entity_instance_count"),
                    "deposited_polymer_entity_instance_count": item.get("rcsb_entry_info", {}).get("deposited_polymer_entity_instance_count"),
                    "deposited_polymer_monomer_count": item.get("rcsb_entry_info", {}).get("deposited_polymer_monomer_count"),
                    "deposited_solvent_atom_count": item.get("rcsb_entry_info", {}).get("deposited_solvent_atom_count"),
                    "deposited_unmodeled_polymer_monomer_count": item.get("rcsb_entry_info", {}).get("deposited_unmodeled_polymer_monomer_count"),
                    "diffrn_radiation_wavelength_maximum": item.get("rcsb_entry_info", {}).get("diffrn_radiation_wavelength_maximum"),
                    "diffrn_radiation_wavelength_minimum": item.get("rcsb_entry_info", {}).get("diffrn_radiation_wavelength_minimum"),
                    "disulfide_bond_count": item.get("rcsb_entry_info", {}).get("disulfide_bond_count"),
                    "entity_count": item.get("rcsb_entry_info", {}).get("entity_count"),
                    "experimental_method": item.get("rcsb_entry_info", {}).get("experimental_method"),
                    "experimental_method_count": item.get("rcsb_entry_info", {}).get("experimental_method_count"),
                    "inter_mol_covalent_bond_count": item.get("rcsb_entry_info", {}).get("inter_mol_covalent_bond_count"),
                    "inter_mol_metalic_bond_count": item.get("rcsb_entry_info", {}).get("inter_mol_metalic_bond_count"),
                    "molecular_weight": item.get("rcsb_entry_info", {}).get("molecular_weight"),
                    "na_polymer_entity_types": item.get("rcsb_entry_info", {}).get("na_polymer_entity_types"),
                    "nonpolymer_entity_count": item.get("rcsb_entry_info", {}).get("nonpolymer_entity_count"),
                    "nonpolymer_molecular_weight_maximum": item.get("rcsb_entry_info", {}).get("nonpolymer_molecular_weight_maximum"),
                    "nonpolymer_molecular_weight_minimum": item.get("rcsb_entry_info", {}).get("nonpolymer_molecular_weight_minimum"),
                    "polymer_composition": item.get("rcsb_entry_info", {}).get("polymer_composition"),
                    "polymer_entity_count": item.get("rcsb_entry_info", {}).get("polymer_entity_count"),
                    "polymer_entity_count_dna": item.get("rcsb_entry_info", {}).get("polymer_entity_count_dna"),
                    "polymer_entity_count_rna": item.get("rcsb_entry_info", {}).get("polymer_entity_count_rna"),
                    "polymer_entity_count_nucleic_acid": item.get("rcsb_entry_info", {}).get("polymer_entity_count_nucleic_acid"),
                    "polymer_entity_count_nucleic_acid_hybrid": item.get("rcsb_entry_info", {}).get("polymer_entity_count_nucleic_acid_hybrid"),
                    "polymer_entity_count_protein": item.get("rcsb_entry_info", {}).get("polymer_entity_count_protein"),
                    "polymer_entity_taxonomy_count": item.get("rcsb_entry_info", {}).get("polymer_entity_taxonomy_count"),
                    "polymer_molecular_weight_maximum": item.get("rcsb_entry_info", {}).get("polymer_molecular_weight_maximum"),
                    "polymer_molecular_weight_minimum": item.get("rcsb_entry_info", {}).get("polymer_molecular_weight_minimum"),
                    "polymer_monomer_count_maximum": item.get("rcsb_entry_info", {}).get("polymer_monomer_count_maximum"),
                    "polymer_monomer_count_minimum": item.get("rcsb_entry_info", {}).get("polymer_monomer_count_minimum"),
                    "selected_polymer_entity_types": item.get("rcsb_entry_info", {}).get("selected_polymer_entity_types"),
                    "solvent_entity_count": item.get("rcsb_entry_info", {}).get("solvent_entity_count"),
                    "structure_determination_methodology": item.get("rcsb_entry_info", {}).get("structure_determination_methodology"),
                    "structure_determination_methodology_priority": item.get("rcsb_entry_info", {}).get("structure_determination_methodology_priority"),
                    "rcsb_entry_container_identifiers__polymer_entity_ids": item.get("rcsb_entry_container_identifiers", {}).get("polymer_entity_ids"),
                }
                for item in self.source.load("core_entry_json")
                if item.get("entry", {}).get("id") is not None
            ]
        )
