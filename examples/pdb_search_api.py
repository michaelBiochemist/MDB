#!/usr/bin/env python

import json

import requests

base_url = "https://search.rcsb.org/rcsbsearch/v2/query"

# payload = {"query": {"type": "terminal", "service": "text","parameters":}, "return_type": "entry"}


def search(payload_file, fulltext_query):
    with open(payload_file) as file:
        payload = json.load(file)

    payload["query"]["nodes"][0]["parameters"]["value"] = fulltext_query

    query_params = requests.utils.quote(json.dumps(payload))
    r = requests.get(base_url + f"?json={query_params}")
    return r.text
    # print(json.dumps(r.json(), indent=4))


print(search("examples/test_payload.json", "P0DTD1"))  # uniprot for groel: 'P0A6F5'

"""
there are 3 protein motion databases we need to merge:
1. Dyndom non-redundant database
2. Dyndom ligon-induced motions database
3. PSCDB (motion database, might not need, also in Dynom)

"""
