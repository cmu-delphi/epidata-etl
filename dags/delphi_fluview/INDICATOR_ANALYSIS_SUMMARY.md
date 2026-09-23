# Design choices for FluView (ILINet)

<!--
After filling this out, place in folder with the relevant dag.
It will act as a record of our decisions and be useful for future reference.
-->

Terms (geo tier, sheet, pull, issue) are defined in the glossary at the top of
`README.md`, which also describes how the pipeline implements the choices below.

### Short description of raw data

<!--
What is the format of the raw data?
Where do we fetch it from?
What observations do we get?
etc
-->

[FluView Interactive](https://gis.cdc.gov/grasp/fluview/fluportaldashboard.html) is a dashboard.
We pull the underlying data through its built-in API. It is meant for internal use, so
there is no documentation and no advance notice of breaking changes.
A metadata endpoint (`GetPhase02InitApp`) describes the geography mappings, the current
season and the available geo tiers. A download endpoint (`PostPhase02DataDownload`) takes a
JSON payload and returns a zip with one CSV per sheet (ILINet, clinical labs, public health
labs); about 200 KB per geo tier compressed. The asset DAG requests the current and prior
season.

Finest geo level is state, plus DC, PR, VI, GU, MP, AS and NYC.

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

Endpoint naming:

| cast-api source           | legacy (Epidata V3) table     | comparable? |
| ------------------------- | ---------------- | -------------- |
| fluview_ilinet            | fluview          | yes |
| fluview_resp_lab_clinical | fluview_clinical | yes |
| fluview_resp_lab_ph       | fluview_public   | NO - this info was not captured in old pipeline. |


#### ILINet fields

`fluview_ilinet` has 10 signals

| CDC column        | new signal        | legacy column | geo coverage |
| ----------------- | ----------------- | ------------- | ------------- |
| %UNWEIGHTED ILI   | ili               | ili           | all tiers |
| % WEIGHTED ILI    | wili              | wili          | no state  (1) |
| ILITOTAL          | num_ili           | num_ili       | all tiers |
| TOTAL PATIENTS    | num_patients      | num_patients  | all tiers |
| NUM. OF PROVIDERS | num_providers     | num_providers | all tiers |
| AGE 0-4           | num_ili_age_0_4   | num_age_0     | no state |
| AGE 5-24          | num_ili_age_5_24  | num_age_1     | no state |
| AGE 25-64         | num_ili_age_25_64 | num_age_2     | NONE      (2) |
| AGE 25-49         | num_ili_age_25_49 | num_age_3     | no state |
| AGE 50-64         | num_ili_age_50_64 | num_age_4     | no state |
| AGE 65            | num_ili_age_65    | num_age_5     | no state |

"all tiers" = nation/HHS/census/state; "no state" = nation/HHS/census only, which is how CDC publishes the age splits and weighted ILI.

1. wILI is *not published at state level* — legacy fell back to `ili` there.
2. Overlapping bucket. `constants.py` defines 11 signals, but `num_ili_age_25_64` lands no data at all — every value is suppressed at source. Legacy agrees (`num_age_2` is NULL at every geo), so this is not a gap.

Worth flagging for review: the legacy `num_age_N` numbering is *not* CDC column order. `num_age_2` is the overlapping 25-64 bucket that contains `num_age_3` (25-49) and `num_age_4` (50-64).


- REGION TYPE
- REGION
- YEAR
- WEEK
- % WEIGHTED ILI
- %UNWEIGHTED ILI
- AGE 0-4
- AGE 25-49
- AGE 25-64
- AGE 5-24
- AGE 50-64
- AGE 65
- ILITOTAL
- NUM. OF PROVIDERS
- TOTAL PATIENTS

- weighted/unweighted ILI
	- Weighted ILI is suppressed at the state geo tier as a rule (4785 of 4786 state rows at
	  issue 202629), and populated at nat/HHS/census. CDC weights by state population.
	- State values are not comparable because reporting is opt-in; certain provider types
	  and age groups (e.g. kids) can be overrepresented.
	- We publish `wili` only where CDC reports it and never at the state geo tier. The
	  legacy pipeline coalesced unweighted ILI into `wili` when weighted was missing
	  (`wili = weighted if not in ('','X') else unweighted`) and dropped a row only when
	  *unweighted* ILI was `X`.
- divided into age groups (many, some overlapping)
	- Only the numerator (# of ILI patients) has these groupings; the denominator (total
	  patients) does not, so they cannot be normalized.
	- All six are mirrored. The legacy age-column mapping is not positional: `num_age_0` is
	  0-4, `num_age_1` is 5-24, `num_age_2` is 25-64 (the overlapping bucket), `num_age_3`
	  is 25-49, `num_age_4` is 50-64, `num_age_5` is 65+.
- Race and sex groupings exist in the fuller API but not in the download feed we use
  (see "Data access"). Less relevant for flu; not mirrored.
  TODO should probably use the API and save snapshots of race/sex breakdowns at least.
- \# of providers and # of patients are coverage signals.

-> report all fields, but can't normalize, so they are published as counts.

Test positivity: the ILINet sheet carries only counts (ILITOTAL, TOTAL PATIENTS, age
buckets), no positivity column. Positivity is a lab concept; the clinical labs sheet
provides PERCENT POSITIVE / PERCENT A / PERCENT B and we publish those.

#### Data access

The dashboard's "Download" button gives CSVs without race and sex groupings, only ages.
The fuller per-grouping API has all groupings.

The asset DAG uses the `PostPhase02DataDownload` POST endpoint (the dashboard's internal
API), which returns a zip of the same three sheets. Its ILINet header carries the age
buckets but no race/sex columns and no positivity, i.e. it matches the CSV download shape,
not the fuller API. Race/sex would need a different endpoint.

TODO should probably save snapshots of race/sex breakdowns at least.

For ease of automation, will use API.

- TODO: do CSV and API data give us the same data? 
- TODO: do CSV or API update sooner?

Open questions (not tested): whether the CSV button and the POST feed return the same
data for the same issue, and which updates sooner.

NREVSS data is also available as a separate CSV download.

#### Historical data

We want the full history, which has no version history before 2010.
States are only available after 2010.
State-level % weighted ILI is dropped for all issues.

The live download returns only the current and prior season (the asset requests
`[season_id-1, season_id]`), so deep history cannot be re-pulled from this feed and the
pre-2015-16 `Combined_prior_to_2015_16.csv` sheet is not extracted. History is therefore
replayed from the legacy zip archive (issues at or after 201740) and from pseudo-raw
files rebuilt from the legacy table (older issues). See "Legacy replay" in `README.md`.

#### NREVSS fields

Available in separate CSVs

##### Clinical labs

`fluview_resp_lab_clinical` has 6 signals

| CDC column       | new signal      | legacy column |
| ---------------- | --------------- | ---------------- |
| TOTAL SPECIMENS  | total_specimens | total_specimens |
| TOTAL A          | positive_a      | total_a |
| TOTAL B          | positive_b      | total_b |
| PERCENT POSITIVE | pct_positive    | percent_positive |
| PERCENT A        | pct_positive_a  | percent_a |
| PERCENT B        | pct_positive_b  | percent_b |

Clean 1:1 correspondence with legacy (Epidata V3).

- REGION TYPE
- REGION
- YEAR
- WEEK
- TOTAL SPECIMENS
- TOTAL A
- TOTAL B
- PERCENT POSITIVE
- PERCENT A
- PERCENT B

##### Public health labs

Covers subset of tests that are forwarded from clinical labs for deeper analysis.
Since this is only tests that were positive for flu, this is a biased dataset (not a random sample of sick folks/tests).
The header shape differs by geo tier (issue 202629). Subtype columns are identical
across geo tiers; only the time columns differ. Column order, with `A (H5)` last:

`fluview_resp_lab_ph` has 9 signals

| CDC column                  | new signal            | legacy column |
| --------------------------- | --------------------- | --------------- |
| TOTAL SPECIMENS             | total_specimens       | total_specimens |
| A (2009 H1N1)               | positive_a_h1n1_2009  | total_a_h1n1 |
| A (H3)                      | positive_a_h3         | total_a_h3 |
| A (Subtyping not Performed) | positive_a_no_subtype | total_a_no_sub |
| H3N2v                       | positive_a_h3n2v      | total_a_h3n2v |
| B                           | positive_b            | total_b |
| BVic                        | positive_b_vic        | total_b_vic |
| BYam                        | positive_b_yam        | total_b_yam |
| A (H5)                      | positive_a_h5         | -- none -- |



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
(e.g. "Season 2024-25" -> 202440). The legacy code handled this with
`offset = 1 if weekly else 0`.

`A (H5)` is in the live feed and was not captured by the legacy pipeline, which is why
the legacy subtype data stalled. This pipeline captures it as `positive_a_h5`.

- REGION TYPE
- REGION
- SEASON_DESCRIPTION
- TOTAL SPECIMENS
- A (2009 H1N1)
- A (H3)
- A (H5)
- A (Subtyping not Performed)
- B
- BVic
- BYam
- H3N2v


#### Age groups

- TODO Want to make sure age group keys format are standardized between sources (e.g. "<1 Years" vs "<1"). Pophive and Nickel as of 2026-09-04 use \["<1", "1-4", "5-17", "18-49", "50-64", "65+", "all"\].
- TODO Want to make sure age group bins are standardized where possible.
	Only really seems possible when we get line-level data (e.g. Nickel) and are binning ages ourselves.
	Mostly just mirror what source gives us.

### Uncertainty

<!--
Should we also publish a mesure of uncertainty (sample size, standard error, or quantiles)?
-->

Mirror sample size (total patients) exactly as given to us.
Nothing else needed since these are measurements, not estimates.
TODO What about % weighted ILI?

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

Weekly (epiweeks).
Published weekly, last known to be published on Friday for the week ending the prior Saturday.
TODO: check publish schedule

Revisions are large, especially in the first few weeks, and happen every week.

Start of season is defined as June 1, and data before that is considered final.
So, e.g., May data may not be fully finalized (but values are expected to be quite low anyway).

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

Geo mapping

| new (geo_type, geo_value) | legacy region |
| ------------------------- | ------------------------------------------------------ |
| nation / us               | nat |
| hhs / 1..10               | hhs1..hhs10 |
| census_division / 1..9    | cen1..cen9 |
| state / <2-letter>        | <2-letter> |
| state / ny_minus_nyc      | ny_minus_jfk  (CDC "New York", excludes NYC) |
| state / nyc               | jfk           (CDC "New York City") |
| state / ny                | ny            (derived on both sides; fill_method='nyc_plus_ny_minus_nyc') |
| --                        | ord, lax - dead since ~2010, API returns -2 no results |


Get: state, HHS, census divisions, nation, plus NYC alone.

Census divisions are live: the asset requests four geo tiers (National, HHS Regions,
Census Divisions, State) and all return data for the current seasons.

Also create: `ny` (below).

- Chicago and Los Angeles are not in the download; NYC is the only sub-state geo. The
  legacy city codes (`ord`/`lax`) have nothing to migrate beyond whatever pre-2010 history
  exists in legacy epidata. cast-api has no `hhs` or `census_division` geo_type precedent
  (only `state`/`county` seeded); this pipeline introduces those names.

When LAX and ORD (Chicago) are reported, their counts are already included in their parent states.

#### NYC

New York arrives split into NYC and the rest of the state (counts from NYC not included), and we publish full NY too.

- We publish `nyc` and `ny_minus_nyc` (spelled out rather than `nys`, which reads like
  "New York State" when it means the opposite) and synthesize `ny` in the reconstruct_ny
  task. Legacy published `nyc`, `nys` and a combined `ny`.
- Combine rule: **count** signals are straight-summed; **rate** signals (`ili`;
  `fluview_resp_lab_clinical` `pct_positive[_a|_b]`) are recomputed as a **pooled ratio**
  (sum the underlying numerator and denominator counts and re-divide), so the denominator
  does the weighting rather than a naive average of two rates. Both parts are required per
  (signal, week) or the `ny` cell is skipped. `ny` rows carry
  `fill_method = 'nyc_plus_ny_minus_nyc'`. `wili` has no `ny` (dropped at state level).
- Open: whether cast-api's geo_value verification accepts `ny_minus_nyc`, `as` and `gu`.

NYC and New York state are both reported.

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

Split by endpoint names:

- ILINet: ILI visists, ILI outpatient, total patient visits, # of reporting healthcare providesr
- Public health labs: speciments positive for a/b/any, total specifiments, % ili
- clinical labs: ...?

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

| cast-api source           | legacy (Epidata V3) table     | comparable? |
| ------------------------- | ---------------- | -------------- |
| fluview_ilinet            | fluview          | yes |
| fluview_resp_lab_clinical | fluview_clinical | yes |
| fluview_resp_lab_ph       | fluview_public   | NO - this info was not captured in old pipeline. |


- Do we really want to call everything FluView? ILINet is the official name of some parts, but also includes data sourced from NREVSS. Split by original data source? NO, see table.
- CDC preferences:
	- Everything is not called FluView. ILINet is the official name of one sheet, and the
	  other two are sourced from NREVSS, so sources are split by original data source: three
	  sources under the `fluview` prefix, `fluview_ilinet`, `fluview_resp_lab_clinical`,
	  `fluview_resp_lab_ph`.
	- CDC asked for **`resp_lab`** for the public health and clinical lab flu data, not
	  `nrevss`: "NREVSS" names the surveillance system and designates lab data for many other
	  pathogens. Variations on that root: `fluview_resp_lab` (umbrella),
	  `fluview_resp_lab_clinical`, `fluview_resp_lab_ph`.

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

Three sources, one per sheet, each backed by its own versioned table:
`fluview_ilinet`, `fluview_resp_lab_clinical`, `fluview_resp_lab_ph`. Signal names carry
no sheet prefix; the source disambiguates. The raw-column to signal mapping is
`ILINET_SIGNALS` / `RESP_LAB_CLINICAL_SIGNALS` / `RESP_LAB_PH_SIGNALS` in
`utils/constants.py`:

- ilinet: `wili` (not at state level), `ili`, `num_ili`, `num_providers`, `num_patients`.
  Age is not in the signal name: `num_ili` has `age_group` strata `0-4`, `5-24`, `25-64`,
  `25-49`, `50-64`, `65+`; every other row has `age_group = 'all'`.
- resp_lab_clinical: `total_specimens`, `positive_a`, `positive_b`, `pct_positive`,
  `pct_positive_a`, `pct_positive_b`
- resp_lab_ph: `total_specimens`, `positive_a_h1n1_2009`, `positive_a_h3`, `positive_a_h5`,
  `positive_a_no_subtype`, `positive_a_h3n2v`, `positive_b`, `positive_b_vic`, `positive_b_yam`
