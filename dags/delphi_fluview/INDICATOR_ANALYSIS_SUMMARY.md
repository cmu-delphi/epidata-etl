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


| cast-api source           | legacy (Epidata V3) table     | comparable? |
| ------------------------- | ---------------- | -------------- |
| fluview_ilinet            | fluview          | yes |
| fluview_resp_lab_clinical | fluview_clinical | yes |
| fluview_resp_lab_ph       | fluview_public   | NO - this info was not captured in old pipeline. |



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
	- weighted not often available. TODO only for HHS and nation level? Or is it randomly missing? Explanation somewhere on the site (we think it's averaging states, weighted by state pop)
	- State values aren't comparable due to pop and age group representativeness issues, since reporting is opt-in. Certain provider types and age groups (e.g. kids) could be overrepresented
	- old epidata pipeline would just coalesce unweighted in when weighted not available
- divided into age groups (many, some overlapping)
	- only numerator (# of ILI patients) has these groupings, denominator (total patients) does not, so can't normalize
	- definitely mirror
- also have race, sex, one more
	- less relevant for flu, more closely related to medical care-seeking behavior and disparities
	- not sure if we want to mirror this, but at least save snapshots
- # of providers, # of patients signals are derived from (coverage)

-> report all fields, but can't normalize, so will just be counts

TODO: also want test positivity. Not available in CSV?

#### Data access

"Download" button to get CSV -- doesn't include race, sex groupings, only ages

vs API access that has all groupings

- TODO: do CSV and API data give us the same data? 
- TODO: do CSV or API update sooner?

Data coming from NREVSS also available as _separate_ CSV download.

#### Historical data

Want the full history of the data, which doesn't include version history before 2010.
Will need to migrate history from the epidata pipeline.
But drop any values we have for % weighed ILI at the state level.
States only available after 2010.

#### NREVSS fields

Available in separate CSVs

##### Public health labs

REGION TYPE
REGION
SEASON_DESCRIPTION
TOTAL SPECIMENS
A (2009 H1N1)
A (H3)
A (H5)
A (Subtyping not Performed)
B
BVic
BYam
H3N2v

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

Get: state, HHS, census regions (still available?), nation + NYC alone

Also create: TODO (maybe after initial V4->V5 migration) Add census regions/census divisions

- (no data for Chicago and Los Angeles since 2010, so why in old code? TODO: check old epidata data)


Need to recreate full NY state (currently split into NYC + rest of NY state)
- suggest publishing rest of NY as "nys"
	- TODO: will this cause issues with geomapping/geovalue verification?
	- old epidata pipeline mirrored nyc and ny_minus_nyc, and then created combined NY state from the two, labelled as "ny"
- combine straight or in a weighted way?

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

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

TODO
