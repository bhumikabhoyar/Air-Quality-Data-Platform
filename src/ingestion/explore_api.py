import json
from openaq_client import get

d = get("locations", {"coordinates": "18.5204,73.8567", "radius": 25000, "limit": 2})
print(json.dumps(d, indent=2)[:3000])