# Design choices for NCHS Mortality

<!--
After filling this out, place in folder with the relevant dag.
It will act as a record of our decisions and be useful for future reference.
-->

*Note* migrate pipeline as-is, and revisit design decisions post-migration.
Only consider fixing actual errors in old processing -- talk to Roni to see if severe enough to address.

### Short description of raw data

<!--
What is the format of the raw data?
Where do we fetch it from?
What observations do we get?
etc
-->

[Socrata endpoint from data.cdc.gov](https://data.cdc.gov/National-Center-for-Health-Statistics/Provisional-COVID-19-Death-Counts-by-Week-Ending-D/r8kw-7aab/about_data)

TODO old docs say we're getting data from Table 1 of [the NCHS dashboard](https://www.cdc.gov/nchs/nvss/vsrr/COVID19/index.htm) but we actually get from [Socrata](https://data.cdc.gov/National-Center-for-Health-Statistics/Provisional-COVID-19-Death-Counts-by-Week-Ending-D/r8kw-7aab/about_data), which has many more columns.

##### Migration details

From 2024-12-16 onwards we have raw data files.
For 2020-2024, we don't have raw files, but dumped from database to create pseudo-raw files. 
Since the old tables are labeled with epiweeks only, the pseudo-raw `report_date` is set to Thursdays, since that is the most common report, and the `reference_date` is Saturdays.
There are definitely differences in processing of an unclear origin. Both pipeline code appears to do the same thing
Old pipeline didn't have geomapping, all mirrored from source.

### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

More or less public domain, but there's is a [DUA on the NCHS website](https://www.cdc.gov/nchs/data_access/restrictions.htm)).
Historically, we used OLS to impute missing states from source-reported HHS and census region/division values, and released the imputed values behind API gate (because we were worried about states witholding getting mad at us).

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

17 cols total, 7 value cols + 10 keys.
Old system reports 13 indicators (calculated all per 100k pop, except pct of expected deaths)


### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

None.
These are direct counts of _all_ reported deaths in the US, there is no measurement error or bias in data collection.

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

Weekly data reported by epiweek.
Started being reported beginning of 2020 (2020w02 or 2020w05).
Data reported with lag of 11-17 days (two weeks after week being reported on).
Significant weekly revisions.

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

state, nation from source

TODO (after v5 migration) add all standard geotypes above state


### Privacy and censoring

<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

None.
Unavailable by NCHS when counts are between 1 and 9, and for weeks where the counts are less than 50% of the expected number, since "these provisional counts are highly incomplete and potentially misleading".

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
Implementation-wise, smoothing goes through the shared macro — see docs/SMOOTHING.md.
-->

None needed, since this is weekly.

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

None.
(only processing is the per-100k-pop rate calculation)

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

Use existing choice.

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

Use existing choice.

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

Use existing choice.
