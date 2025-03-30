#!/usr/bin/env python

import json

import requests

base_url = "https://search.rcsb.org/rcsbsearch/v2/query"

return_type = ["entry", "assembly", "polymer_entity", "non_polymer_entity", "polymer_instance", "mol_definition"]
pdb_code = "1kp8"

{"query": {"type": "terminal", "service": "text", "return_type": "entry"}}


r = requests.get("/".join([base_url, return_type[0], pdb_code]))

response = json.loads(r.text)

with open(pdb_code + "-" + return_type[0] + "_response.json", "w") as W:
    json.dump(response, W, indent=4)

"""
r_container = response['rcsb_entry_container_identifiers']
for assembly_id in r_container['assembly_ids']:

    url = '/'.join([base_url,return_type[1],pdb_code,assembly_id])
    print(url)
    r = requests.get(url)
    response = json.loads(r.text)

    with open(pdb_code+'-'+return_type[1]+'-'+assembly_id+'_response.json','w') as W:
        json.dump(response,W,indent=4)

for polymer_entity_id in r_container['polymer_entity_ids']:
    url = '/'.join([base_url,return_type[2],pdb_code,polymer_entity_id])
    print(url)
    r = requests.get(url)
    response = json.loads(r.text)

    with open(pdb_code+'-'+return_type[2]+'-'+polymer_entity_id+'_response.json','w') as W:
        json.dump(response,W,indent=4)

"""
"""
ec: 5.6.1.7,
    "uniprot_ids": P0A6F5

Valuable Fields

citation (length?)
"""
