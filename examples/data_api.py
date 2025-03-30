#!/usr/bin/env python

import json

import requests

base_url = "https://data.rcsb.org/rest/v1/core"

return_type = ["entry", "assembly", "polymer_entity", "non_polymer_entity", "polymer_instance", "mol_definition"]
pdb_code = "1kp8"

r = requests.get("/".join([base_url, return_type[0], pdb_code]))

response = json.loads(r.text)

with open(pdb_code + "-" + return_type[0] + "_response.json", "w") as W:
    json.dump(response, W, indent=4)

r_container = response["rcsb_entry_container_identifiers"]
for assembly_id in r_container["assembly_ids"]:

    url = "/".join([base_url, return_type[1], pdb_code, assembly_id])
    print(url)
    r = requests.get(url)
    response = json.loads(r.text)

    with open(pdb_code + "-" + return_type[1] + "-" + assembly_id + "_response.json", "w") as W:
        json.dump(response, W, indent=4)

for polymer_entity_id in r_container["polymer_entity_ids"]:
    url = "/".join([base_url, return_type[2], pdb_code, polymer_entity_id])
    print(url)
    r = requests.get(url)
    response = json.loads(r.text)

    with open(pdb_code + "-" + return_type[2] + "-" + polymer_entity_id + "_response.json", "w") as W:
        json.dump(response, W, indent=4)
"""
Valuable Fields
citation (use to get count)
rcsb_primary_citation

rcsb_entry_container_identifiers
    entity_ids
    non_polymer_entity_ids
    polymer_entity_ids


in polymer_entity:
    "rcsb_enzyme_class_combined/"ec"
    "uniprot_ids": P0A6F5

citation (length?)
"""
