# Design choices for FluView (ILINet)

<!--
After filling this out, place in folder with the relevant dag.
It will act as a record of our decisions and be useful for future reference.
-->

### Short description of raw data

<!--
What is the format of the raw data?
Where do we fetch it from?
What observations do we get?
etc
-->

[FluView Interactive](https://gis.cdc.gov/grasp/fluview/fluportaldashboard.html) is a dashboard.
We can pull underlying data using the built-in API (really intended for internal use, so no documentation or advance notice of breaking changes).
A metadata endpoint (`GetPhase02InitApp`) describes the geography mappings, the current
season and the available geo tiers. A download endpoint (`PostPhase02DataDownload`) takes a
JSON payload and returns a zip with one CSV per sheet (ILINet, clinical labs, public health
labs); about 200 KB per geo tier compressed. The asset DAG requests the current and prior
season.

Finest geolevel is state + DC + PR + NYC


### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

Public domain, should be able to share publicly.

### Values

<!--
What columns are available (names, meaning, data types)?
Which do we want to mirror, and back up but not mirror?
What are the units of the raw data?
Which units to we want to keep vs transform (e.g. percents to proportions)?
-->

Columns provided by source:

| Column | Data Type | Meaning |
| -------- | -------- | -------- |
| name | format | meaning
|  |  |


#### ILINet fields

REGION TYPE
REGION
YEAR
WEEK
% WEIGHTED ILI
%UNWEIGHTED ILI
AGE 0-4
AGE 25-49
AGE 25-64
AGE 5-24
AGE 50-64
AGE 65
ILITOTAL
NUM. OF PROVIDERS
TOTAL PATIENTS

- weighted/unweighted ILI
	- weighted not often available. ~~TODO only for HHS and nation level? Or is it randomly missing?~~ **Verified (2026-07): weighted ILI is systematically suppressed at the STATE level — 4785/4786 state rows suppressed (100.0%) at issue 202629. It is populated at nat/HHS/census. So it's a geo-level rule, not random.** Explanation somewhere on the site (we think it's averaging states, weighted by state pop)
	- State values aren't comparable due to pop and age group representativeness issues, since reporting is opt-in. Certain provider types and age groups (e.g. kids) could be overrepresented
	- old epidata pipeline would just coalesce unweighted in when weighted not available (verified: `wili = weighted if not in ('','X') else unweighted`; row dropped only when *unweighted* ILI is X)
- divided into age groups (many, some overlapping)
	- only numerator (# of ILI patients) has these groupings, denominator (total patients) does not, so can't normalize
	- definitely mirror. **Age→field remap is not positional** (verified §11): old DB order is age0=0-4, age1=5-24, age2=25-64 (the overlapping bucket, kept), age3=25-49, age4=50-64, age5=65+. All six kept.
- also have race, sex, one more
	- less relevant for flu, more closely related to medical care-seeking behavior and disparities
	- not sure if we want to mirror this, but at least save snapshots
- # of providers, # of patients signals are derived from (coverage)

-> report all fields, but can't normalize, so will just be counts

TODO: also want test positivity. Not available in CSV? **Partial (2026-07):
the `PostPhase02DataDownload` feed our asset uses returns NO positivity column
for ILINet — only counts (ILITOTAL, TOTAL PATIENTS, age buckets). Positivity is a
clinical/public-lab concept; the ILINet sheet doesn't carry it. If we want ILINet
positivity we'd have to derive or source it elsewhere. NREVSS clinical labs DO
provide PERCENT POSITIVE / PERCENT A / PERCENT B.**

#### Data access

"Download" button to get CSV -- doesn't include race, sex groupings, only ages

vs API access that has all groupings

**What our asset actually uses (2026-07):** the `PostPhase02DataDownload`
POST endpoint (the dashboard's internal API), not the CSV "Download" button. It
returns a zip of the same 3 sheets. Verified its ILINet header carries the age
buckets but **no race/sex columns and no positivity** — i.e. the POST feed
matches the CSV-download shape, not the fuller per-grouping API. If we want
race/sex we'd need a different endpoint/query.

- TODO: do CSV and API data give us the same data? *(not tested — would need to
  compare the CSV-button export against the POST feed for the same issue)*
- TODO: do CSV or API update sooner? *(not tested)*

Data coming from NREVSS also available as _separate_ CSV download.

#### Historical data

Want the full history of the data, which doesn't include version history before 2010.
Will need to migrate history from the epidata pipeline.
But drop any values we have for % weighed ILI at the state level.
States only available after 2010.

**Confirms migration (not re-scrape) is required (2026-07):** our live
download only returns the current + prior season (the asset requests
`[season_id-1, season_id]`). Deep history is not re-pullable from this feed, so
full history has to come from the old epidata DB. Also, the pre-2015-16
`Combined_prior_to_2015_16.csv` sheet is **not extracted by our asset** at all —
another reason pre-2015 data must come via migration.

**DONE (2026-09):** history is replayed from the legacy zip archive (issues >= 201740) and
from pseudo-raw files rebuilt out of the legacy table (older issues). See "Legacy replay"
in `README.md`.

#### NREVSS fields

Available in separate CSVs

##### Public health labs

Header shape differs by geo tier (verified live 2026-07, issue 202629). Subtype columns are
identical across geo tiers; only the time columns differ. Live column order (note `A (H5)`
is the **last** column):

nat / hhs / census (WEEKLY):
REGION TYPE
REGION
YEAR
WEEK
TOTAL SPECIMENS
A (2009 H1N1)
A (H3)
A (Subtyping not Performed)
B
BVic
BYam
H3N2v
A (H5)

state (SEASONAL): same columns, but `SEASON_DESCRIPTION` replaces `YEAR`+`WEEK`
(one fewer column). Normalize picks the time shape per row: weekly rows use
`year, week`; rows with a season use week 40 of the season's starting year
(e.g. "Season 2024-25" → 202440). Old epidata code handled this with
`offset = 1 if weekly else 0`.

Note: `A (H5)` is present in the live feed but was NOT captured by the old
epidata pipeline — that omission is why the served subtype data stalled. We
will capture it.

##### Clinical labs

REGION TYPE
REGION
YEAR
WEEK
TOTAL SPECIMENS
TOTAL A
TOTAL B
PERCENT POSITIVE
PERCENT A
PERCENT B

### Uncertainty

<!--
Should we also publish a mesure of uncertainty (sample size, standard error, or quantiles)?
-->

Mirror sample size (total patients) exactly as given to us.
Nothing else needed since these are measurements, not estimates.
What about % weighted ILI?

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

Weekly (epiweeks).
Published weekly, last known to be published on Friday for last week ending Saturday
TODO: check publish schedule 

Revisions are large, especially significant in first few weeks.
Happen every week.

Start of season defined as June 1, and data before that is determined to be finalized.
So, e.g., May data may not be fully finalized (but values are expected to be quite low anyway)

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

Get: state, HHS, census regions, nation + NYC alone

**Census regions: still available (verified 2026-07)** — the asset requests
4 geo tiers (National, HHS Regions, Census Divisions, State) and all return data for
the current seasons. So census divisions are live, not deprecated.

Also create: none

- Chicago and Los Angeles: **not in the current download** (verified: the 4 geo tiers
  fetched are nation/HHS/census/state; no city sub-rows). NYC is the only
  sub-state geo still present. So the old city codes (`ord`/`lax`) are dead —
  nothing to migrate for them beyond whatever pre-2010 history exists in old
  epidata. **No geo_type precedent for HHS or census in cast-api yet** (only
  `state`/`county` seeded); we'll be introducing those geo_type names.


Need to recreate full NY state (currently split into NYC + rest of NY state)
- suggest publishing rest of NY as "nys"
	- TODO: will this cause issues with geomapping/geovalue verification?
	- old epidata pipeline mirrored nyc and nys, and then created combined NY state from the two, labelled as "ny"
- combine straight or in a weighted way?
	- **DONE (2026-08, pipeline):** publish `nyc` and `ny_minus_nyc` (spelled out
	  rather than `nys`, which reads like "New York State" when it means the
	  opposite), and synthesize
	  combined `ny` (reconstruct_ny task). Combine rule: **count** signals are
	  straight-summed; **rate** signals (`ili`; `fluview_resp_lab_clinical`
	  `pct_positive[_a|_b]`) are
	  recomputed as a **pooled ratio** (sum the underlying numerator/denominator
	  counts and re-divide), so the denominator does the weighting rather than a
	  naive average of two rates. Both parts required per (signal, week) or the
	  ny cell is skipped. `ny` rows tagged `fill_method = 'nyc_plus_ny_minus_nyc'`. wILI
	  has no ny (dropped at state level). Geo-value verification against cast-api
	  still open.

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
-->

None

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

None

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

TODO depends on display name separation

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

- TODO: Do we really want to call everything FluView? ILINet is the official name of some parts, but also includes data sourced from NREVSS. Split by original data source?
	- **DONE (2026-08):** split by original data source. Three sources under the
	  `fluview` prefix: `fluview_ilinet`, `fluview_resp_lab_clinical`,
	  `fluview_resp_lab_ph`.
- TODO: Maybe ask source folks what name they prefer (Roni to ask)
	- **DONE (2026-08):** CDC came back asking for **`resp_lab`** for the public
	  health & clinical lab flu data, *not* `nrevss` — "NREVSS" names the
	  surveillance system and is used to designate lab data for many other
	  pathogens. Variations on that root: `fluview_resp_lab` (umbrella),
	  `fluview_resp_lab_clinical`, `fluview_resp_lab_ph`.

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

Three sources, one per CDC sheet, each backed by its own versioned table:
`fluview_ilinet`, `fluview_resp_lab_clinical`, `fluview_resp_lab_ph`. Signal names carry
no sheet prefix; the source disambiguates. The raw-column to signal mapping is
`ILINET_SIGNALS` / `RESP_LAB_CLINICAL_SIGNALS` / `RESP_LAB_PH_SIGNALS` in
`utils/constants.py`:

- ilinet: `wili` (not at state level), `ili`, `num_ili`, `num_providers`, `num_patients`,
  `num_ili_age_{0_4,5_24,25_64,25_49,50_64,65}`
- resp_lab_clinical: `total_specimens`, `positive_a`, `positive_b`, `pct_positive`,
  `pct_positive_a`, `pct_positive_b`
- resp_lab_ph: `total_specimens`, `positive_a_h1n1_2009`, `positive_a_h3`, `positive_a_h5`,
  `positive_a_no_subtype`, `positive_a_h3n2v`, `positive_b`, `positive_b_vic`, `positive_b_yam`
