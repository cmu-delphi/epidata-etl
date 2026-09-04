# Design choices for Flusurv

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

### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

Public domain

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

Don't add RSV and COVID yet, only after migration date

#### Demographic splits

Many groups: age groups (many many, and many overlapping), race/ethnicity, sex, flu A/B.

TODO: add info about these legacy signals to epiportal

#### Backfill

Significant

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

Weekly

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

Participating regions were chosen to be representative of the entire country, demographically, etc (without having to actually track all states).

From source: "Flusurv-NET catchment" = contiguous set of counties that agreed to participate, that have very sparsely populated boundaries so that we can be pretty sure of where people within that catchment went within the catchment for medical care.

Should assign each to the state that contains it (not entirely sure that they don't cross state boundaries, but usually referred to by state name, and organized by state that the catchment falls within).

- TODO paper that addresses this?
- TODO disaggregrate into counties and then reaggregate to higher levels? No, we're missing (many) counties so no reason to do this
- TODO aggregate to nation just by averaging together catchment areas by pop -- they're designed to be representative of the nation as a whole



### Privacy and censoring

<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
Implementation-wise, smoothing goes through the shared macro — see docs/SMOOTHING.md.
-->

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->
