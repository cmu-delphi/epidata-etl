# Fluview Data Investigation

- Original pipeline source [here](https://github.com/cmu-delphi/delphi-epidata/tree/dev/src/acquisition/fluview).

## Source

The data comes from a public CDC API. There is a metadata endpoint, which
describes the geography mappings, the current season, and the available data
tiers. There is a data download endpoint, which accepts a JSON payload
describing the desired data and returns a zip file containing csvs for each
signal sheet. Each zip file is about 200KB and ~723KB uncompressed.

## Data Suppression Investigation

From the most recent data download (2026-03-05), we see that wILI data is just
never reported for state level data. The script below reports

```
nat: 0/73 wILI suppressed (0.0%)
hhs: 0/730 wILI suppressed (0.0%)
cen: 0/657 wILI suppressed (0.0%)
sta: 3773/3774 wILI suppressed (100.0%)
```

The original pipeline was designed to handle this, by filling wILI with ILI
values when an X is encountered. A little strange though, that it frames it as a
rare fallback, rather than a regular occurrence.

```py
import io, zipfile, csv, requests
from collections import defaultdict

METADATA_URL = "https://gis.cdc.gov/grasp/flu2/GetPhase02InitApp?appVersion=Public"
DOWNLOAD_URL = "https://gis.cdc.gov/grasp/flu2/PostPhase02DataDownload"
HEADERS = {"User-Agent": "delphibot/1.0 (+https://delphi.cmu.edu/)"}

data = requests.get(METADATA_URL, headers=HEADERS).json()

def get_tier_id(name):
    for row in data["regiontypes"]:
        if row["description"] == name:
            return row["regiontypeid"]

season_id = int(data["mmwr"][-1]["seasonid"])
season_ids = [season_id - 1, season_id]

tier_configs = {
    "nat": (get_tier_id("National"), [0]),
    "hhs": (get_tier_id("HHS Regions"), sorted(set(r["hhsregionid"] for r in data["hhsregion"]))),
    "cen": (get_tier_id("Census Divisions"), sorted(set(r["censusregionid"] for r in data["censusregions"]))),
    "sta": (get_tier_id("State"), sorted(set(r["stateid"] for r in data["states"]))),
}

def entry(num, name=None):
    return {"ID": num, "Name": name if name else num}

for tier, (tier_id, location_ids) in tier_configs.items():
    resp = requests.post(DOWNLOAD_URL, json={
        "AppVersion": "Public",
        "DatasourceDT": [entry(1, "ILINet"), entry(0, "WHO_NREVSS")],
        "RegionTypeId": tier_id,
        "SubRegionsDT": [entry(loc) for loc in location_ids],
        "SeasonsDT": [entry(s) for s in season_ids],
    }, headers=HEADERS)

    total = wili_x = 0
    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        with zf.open("ILINet.csv") as f:
            for row in csv.reader(io.StringIO(f.read().decode("utf-8"))):
                if len(row) < 6 or row[0] == "REGION TYPE":
                    continue
                if row[5] == "X":
                    continue
                total += 1
                if row[4] == "X":
                    wili_x += 1

    print(f"{tier}: {wili_x}/{total} wILI suppressed ({100*wili_x/total:.1f}%)")
```
