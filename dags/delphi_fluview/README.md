# Fluview Data Investigation

Migration facts, legacy replay and deferred ideas live in `FLUVIEW.md`.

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

METADATA_URL = "https://gis.cdc.gov/flu2/GetPhase02InitApp?appVersion=Public"
DOWNLOAD_URL = "https://gis.cdc.gov/flu2/PostPhase02DataDownload"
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
× 3 sheets), emitting one asset per sheet (`fluview/ilinet`,
`fluview/resp_lab_clinical`, `fluview/resp_lab_ph`). The `fluview` pipeline DAG
(`fluview_pipeline.py`) consumes all
three and versions **each sheet into its own table**. Design rationale lives in
`RESEARCH.md` (engineering companion) and `INDICATOR_ANALYSIS_SUMMARY.md`
(the official spec). It follows the nrevss pipeline template.

Flow: `resolve_pipeline_config` → `create_schemas` + `create_long_table_*` →
`pull_*` → `normalize_*` → `insert_*` → `reconstruct_ny_*` → per-sheet
versioning → cleanup.

### Three sources, one DAG

Each CDC sheet is published as its own cast-api source, backed by its own
versioned table in the shared `fluview_versioned` schema — the same
one-DAG-many-versioned-tables pattern `claims_data` uses for
`inpatient_adm` / `outpatient_ov`:

| Sheet                               | cast-api source             | Table                                 |
|-------------------------------------|-----------------------------|---------------------------------------|
| `ILINet.csv`                        | `fluview_ilinet`            | `fluview_versioned.ilinet`            |
| `ICL_NREVSS_Clinical_Labs.csv`      | `fluview_resp_lab_clinical` | `fluview_versioned.resp_lab_clinical` |
| `ICL_NREVSS_Public_Health_Labs.csv` | `fluview_resp_lab_ph`       | `fluview_versioned.resp_lab_ph`       |

#### Why `resp_lab` and not `nrevss`

CDC asked us to publish the two lab sheets under the term **`resp_lab`** rather
than `nrevss`: "NREVSS" names the surveillance system, and that name is used to
designate lab data for many other pathogens, so it is the wrong label for these
flu-specific tables. `fluview_resp_lab` is the umbrella term;
`fluview_resp_lab_clinical` is the clinical-lab sheet and `fluview_resp_lab_ph`
the public-health-lab sheet. The CDC file names still say `ICL_NREVSS_*` — that
is the vendor's naming and we leave it alone.

Why split rather than one `fluview_versioned.main`:

- cast-api has no per-source signal filter — a source *is* a table
  (`SOURCE_TO_TABLE_NAME`), so three endpoints over one table would return
  identical results.
- The metadata materialized views (`*_time_value`, `*_other_keys`, `*_latest`)
  are per table. The public-health-lab **state** tier is seasonal, so its
  `time_value` is always week 40; sharing a table would drag ILINet's and the
  clinical labs' coverage and time-range metadata down with it.
- The versioning queue keys on `(dag_id, version_table_name)`, so the three
  version independently.

They stay in **one** DAG because they come from one CDC download and are one
atomic issue: they should succeed or fail together for a given issue.

### Shape

- **Long / vanilla base table, one per sheet.** Each is
  `(signal, geo_type, geo_value, fill_method, time_value, value)` + report_time.
  Flu type/subtype and ILINet age buckets are folded into the `signal` name
  ("Option A"), so there are **no extra key columns**. Signal vocabulary lives in
  `utils/constants.py` (`ILINET_SIGNALS` / `RESP_LAB_CLINICAL_SIGNALS` /
  `RESP_LAB_PH_SIGNALS`).

- **Signal names carry no sheet prefix.** The source name already says which
  sheet a signal came from, so clinical positivity is
  `fluview_resp_lab_clinical` / `pct_positive`, not `clinical_pct_positive`. Note
  this makes `total_specimens`, `positive_a` and `positive_b` appear in *both*
  `fluview_resp_lab_clinical` and `fluview_resp_lab_ph` — they are genuinely
  different measurements (clinical labs vs. public-health labs) and the source
  disambiguates them.

- **Pull can't use `S3ToPostgresOperator`.** The CDC CSVs keep a 1-line preamble
  before the header, and the header names have spaces / `%` / parens that aren't
  valid Postgres identifiers. `utils/fluview_tasks.py` strips the preamble,
  rewrites the header to safe snake_case names, concatenates tiers, and COPYs to
  an all-TEXT staging table.

- **Public-health-lab state tier is seasonal.** Its `SEASON_DESCRIPTION` replaces
  `YEAR, WEEK`, so it's pulled and normalized separately (`time_mode='seasonal'`,
  `epiweek = week 40 of the season's start year`) from the weekly nat/hhs/cen
  tiers. Both land in the same `resp_lab_ph` long table.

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
| Census Divisions  | `census_division` | division number `1`-`9`   |
| States            | `state`   | 2-letter abbrev                   |

CDC sends census divisions as *names* ("New England"), not numbers; the nine are
mapped explicitly in `normalize_table.sql`. `census_division` + numeric geo_value
matches the repo convention used by the geomap crosswalk, nssp and sleepcycle —
the legacy epidata `cen1`..`cen9` codes correspond to divisions `1`..`9`.

### New York reconstruction

CDC never emits a full New York row — it reports `New York` (NY **excluding**
NYC → `ny_minus_nyc`) and `New York City` (`nyc`) separately. Like the old
epidata
pipeline, we synthesize a combined `ny` (`reconstruct_ny_*` task +
`include/sql/fluview/reconstruct_ny.sql`), once per sheet against that sheet's
own long table:

- **Count signals** (num_ili, num_patients, providers, age buckets, resp-lab
  specimen & positive counts) → **straight sum** of `nyc` + `ny_minus_nyc`.
- **Rate signals** (`fluview_ilinet` `ili`; `fluview_resp_lab_clinical`
  `pct_positive`,
  `pct_positive_a`, `pct_positive_b`) → **recomputed as a pooled ratio**
  `scale * Σnumerator / Σdenominator`, i.e. combine the underlying
  numerator/denominator counts and re-divide — **not** an average of the two
  rates. This resolves the spec's open "straight vs. weighted combine" question:
  the denominator (patients / specimens) provides the implicit weighting.
  Every rate's numerator and denominator live in the same sheet, so no sheet
  needs to read another's table. `fluview_resp_lab_ph` publishes only counts, so it
  has no rate reconstruction.
- Both `nyc` **and** `ny_minus_nyc` must contribute for a given `(signal, week)`,
  else that `ny` cell is skipped (a partial sum would understate the state).
- `ny` rows are tagged `fill_method = 'nyc_plus_ny_minus_nyc'` to flag their
  derived provenance (`nyc`/`ny_minus_nyc` keep `'source'`).
