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

Also create: none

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

TODO depends on display name separation

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

- TODO: Do we really want to call everything FluView? ILINet is the official name of some parts, but also includes data sourced from NREVSS. Split by original data source?
- TODO: Maybe ask source folks what name they prefer (Roni to ask)

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

TODO
