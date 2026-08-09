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

## Pipeline (`fluview` DAG)

`fluview_asset.py` downloads the CDC zips and lands 12 objects in S3 (4 geo tiers
× 3 sheets), emitting one asset per sheet (`fluview/ilinet`, `fluview/clinical`,
`fluview/public`). The `fluview` pipeline DAG (`fluview_pipeline.py`) consumes all
three and versions the result into `fluview_versioned.main`. Design rationale
lives in `RESEARCH.md` (engineering companion) and `INDICATOR_ANALYSIS_SUMMARY.md`
(the official spec). It follows the nrevss pipeline template.

Flow: `resolve_pipeline_config` → `create_schemas` + `create_long_table` →
`pull_*` → `normalize_*` → `insert_*` → `reconstruct_ny` → versioning → cleanup.

### Shape

- **Long / vanilla base table.** One `fluview_versioned.main` with
  `(signal, geo_type, geo_value, fill_method, time_value, value)` + report_time.
  Flu type/subtype and ILINet age buckets are folded into the `signal` name
  ("Option A"), so there are **no extra key columns**. Signal vocabulary lives in
  `utils/constants.py` (`ILINET_SIGNALS` / `CLINICAL_SIGNALS` / `PUBLIC_SIGNALS`).

- **Pull can't use `S3ToPostgresOperator`.** The CDC CSVs keep a 1-line preamble
  before the header, and the header names have spaces / `%` / parens that aren't
  valid Postgres identifiers. `utils/fluview_tasks.py` strips the preamble,
  rewrites the header to safe snake_case names, concatenates tiers, and COPYs to
  an all-TEXT staging table.

- **Public-labs state tier is seasonal.** Its `SEASON_DESCRIPTION` replaces
  `YEAR, WEEK`, so it's pulled and normalized separately (`time_mode='seasonal'`,
  `epiweek = week 40 of the season's start year`) from the weekly nat/hhs/cen
  tiers.

- **`time_value`** = the epiweek's week-ending Saturday, computed in SQL from the
  "MMWR week 1 contains Jan 4" identity.

- **wILI** is dropped at the state level (systematically suppressed and not
  comparable across states); we do **not** fall back to unweighted ILI there.

### Geo mapping

CDC `REGION TYPE`/`REGION` → `geo_type`/`geo_value` (see
`include/sql/fluview/normalize_table.sql`):

| REGION TYPE       | geo_type  | geo_value                         |
|-------------------|-----------|-----------------------------------|
| National          | `nation`  | `us`                              |
| HHS Regions       | `hhs`     | region number                     |
| Census Divisions  | `census`  | division number                   |
| States            | `state`   | 2-letter abbrev                   |

### New York reconstruction

CDC never emits a full New York row — it reports `New York` (NY **excluding**
NYC → `nys`) and `New York City` (`nyc`) separately. Like the old epidata
pipeline, we synthesize a combined `ny` (`reconstruct_ny` task +
`include/sql/fluview/reconstruct_ny.sql`):

- **Count signals** (num_ili, num_patients, providers, age buckets, clinical/
  public specimen & positive counts) → **straight sum** of `nyc` + `nys`.
- **Rate signals** (ili, clinical_pct_positive/_a/_b) → **recomputed as a pooled
  ratio** `scale * Σnumerator / Σdenominator`, i.e. combine the underlying
  numerator/denominator counts and re-divide — **not** an average of the two
  rates. This resolves the spec's open "straight vs. weighted combine" question:
  the denominator (patients / specimens) provides the implicit weighting.
- Both `nyc` **and** `nys` must contribute for a given `(signal, week)`, else that
  `ny` cell is skipped (a partial sum would understate the state).
- `ny` rows are tagged `fill_method = 'nyc_plus_nys'` to flag their derived
  provenance (`nyc`/`nys` keep `'source'`).
