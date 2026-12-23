"""Optional City of Chicago sample. Never replaces the supplied data."""
import csv
import io
from pathlib import Path
from urllib.request import urlopen
from urllib.parse import urlencode

fields = "trip_id taxi_id trip_start_timestamp trip_end_timestamp trip_seconds trip_miles pickup_census_tract dropoff_census_tract pickup_community_area dropoff_community_area fare tips tolls extras trip_total payment_type company pickup_centroid_latitude pickup_centroid_longitude pickup_centroid_location dropoff_centroid_latitude dropoff_centroid_longitude dropoff_centroid_location".split()
query = urlencode({"$limit": 1000, "$order": "trip_start_timestamp,trip_id", "$select": ",".join(fields)})
url = "https://data.cityofchicago.org/resource/ajtu-isnz.csv?" + query
with urlopen(url, timeout=90) as response:
    rows = list(csv.reader(io.StringIO(response.read().decode("utf-8-sig"))))
if rows[0] != fields or len(rows) != 1001 or any(len(r) != len(fields) for r in rows):
    raise ValueError("Check portal schema or response")
target = Path(__file__).resolve().parents[1] / "data/sample_1000.csv"
target.parent.mkdir(exist_ok=True)
with target.open("x", newline="", encoding="utf8") as f:
    csv.writer(f, quoting=csv.QUOTE_ALL).writerows(rows)
print(target)
