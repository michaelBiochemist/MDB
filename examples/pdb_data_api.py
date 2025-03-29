import json

import requests

base_url = "https://search.rcsb.org/rcsbsearch/v2/query"

payload = {"query": {"type": "terminal", "service": "text"}, "return_type": "entry"}
query_params = requests.utils.quote(json.dumps(payload))
r = requests.get(base_url + f"?json={query_params}")
print(json.dumps(r.json(), indent=4))

"""
there are 3 protein motion databases we need to merge:
1. Dyndom non-redundant database
2. Dyndom ligon-induced motions database
3. PSCDB (motion database, might not need, also in Dynom)


"""
