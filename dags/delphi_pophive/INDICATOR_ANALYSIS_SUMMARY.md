# Design choices for EPIC Cosmos by Pophive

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

Weekly counts of emergency department encounters for RSV, COVID, flu, plus denominator.
Percents are provided.
They are calculated from raw counts by Pophive in their cleaning process.
Weeks are epiweek, dates given are Saturdays (last day of each week).
Published about twice a month as CSV via GitHub (public) at state and national granularity.
Also available split by age groups (<1, 1-4, 5-17, 18-49, 50-64, 65+).
Low sample sizes (<10) are replaced with the value 5, _and_ flagged in a separate column as being suppressed.

### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

No publishing restrictions as we are mirroring a source that is provided publically by Pophive. Per the [documentation](https://github.com/PopHIVE/Ingest), this source is provided under the Creative Commons Attribution 4.0, which requires a citation of this [DOI](https://doi.org/10.5281/zenodo.17345935) to publish research using these data.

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
| geography | Int (count) | State FIPS, 0 for nation
| age | Int (count) | Age groups (1-4, 5-17, 18-49, 50-64, 65+)
| time | Date | Date of the Saturday denoting the week
| epic_n_rsv | Int (count) | Count of RSV cases
| epic_n_covid | Int (count) | Count of COVID-19 cases
| epic_n_flu | Int (count) | Count of Influenza cases
| epic_n_all_encounters_weekly | Int (count) | Count of all encounters
| epic_pct_rsv | Float (percentage) | Percentage of encounters with positive RSV case
| epic_pct_covid | Float (percentage) | Percentage of encounters with positive COVID-19 case
| epic_pct_flu | Float (percentage) | Percentage of encounters with positive Influenza case
| epic_suppressed_flag_rsv | Boolean | Flag to denote whether the case count was suppressed
| epic_suppressed_flag_covid | Boolean | Flag to denote whether the case count was suppressed
| epic_suppressed_flag_flu | Boolean | Flag to denote whether the case count was suppressed
| epic_suppressed_flag_all_encounters_weekly | Boolean | Flag to denote whether the encounter count was suppressed
|  |  |

Of these, we want to report percent (but converted to proportion, between 0 and 1) plus standard error (calculated by us), plus report the suppression status.
Suppressed values will be reported as values of 5 (so mirrored as-is), and tagged with a specific missingness code in an auxiliary table.

For now, we will not report sample sizes (`n`s); these are less descriptive than standard error _and_ can also be back-calculated by users from proportions and standard errors if desired.
(Ideally we would aim for reporting value + standard error as the default field combination for all sources and indicators.)
We want to back up all fields.

#### How to report standard errors?

Idea: Store standard error as additional column connected to value.
The new API (Epidata v5) lets users select a _subset_ of columns available.
Using that feature and depending on how we present code examples, we can make API output look either like the value and standard error are linked, _OR_ like they are stored separately and available as separate indicators.
But this is independent from how we _store_ the data.

Arguments for storing value and standard error in the same table:

- Users will never use standard error by itself, so it's not really a separate indicator.
- Providing the fields linked means that users who _do_ want to use standard error can do so more conveniently.
I.e. they don't need to fetch the fields separately and then join them together.
- Given our more flexible new API and that fewer users will be using the API than using EpiVis/EpiPortal (probably), we don't need to worry so much about making the API-based mental model of our data organization match EpiPortal/EpiVis presentation.

Important: We want consistency in how EpiVis/EpiPortal (and also the API, although somewhat less important) to give users a _consistent mental model_ of how indicators and indicator sets are organized.

#### How to report suppressed values?

Ideally, report censored values as special non-numeric value, rather than reporting the censored value of 5 plus the suppressed flag.
However, there are issues with storing this directly in the value column because of strict typing of database fields.
We want to avoid using numeric censored codes (like -99).
Those are confusing and not generalizable, e.g. one indicator might have values that go down to -99.

If we want a general approach with shared codes indicating censoring, etc, that seems to bring us back to missingness codes.
Suppressed values will be reported as values of 5 (so mirrored as-is), and tagged with a specific missingness code in an auxiliary table, _not_ in the main data table.
Since our past experience indicates that few people use missingness codes, we don't want to require the average user to find and decode the missingness code field, and then to fill in values for the censored observations.
This seems like too much start-up work for the average user.
Additionally, if we want Pophive to switch to using our version of the Epic Cosmos data, we should keep the data as they currently use it, for easy integration into their systems.

### Uncertainty

<!--
Should we also publish a mesure of uncertainty (sample size, standard error, or quantiles)?
-->

Yes, report standard error to accompany proportions.
We want to do this as a standard choice in the future (and prefer standard error over sample size since it's more descriptive and useful for plotting).

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

This is a weekly signal (epiweek, date given by the source is the last Saturday in the week).
Publishing frequency is inconsistent, but hovers around twice a month. When it is published, a revision of the entire dataset is given.
Pophive has mentioned that they may change this in the future, but will contact us first.

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

Pophive publishes state and nation.
The only transformation for this source will be geo aggregation to HHS regions.
Also census divisions -- this is the standard reporting region for public health.
Note: these do not include territories, unlike HHS regions.
Should be taken care of automatically by geomapper.

We find that national values reported directly by Pophive _don't_ match national values calculated by us as sums of state counts.
This likely means that the national counts incorporate non-censored data (instead of using the low-counts data post-censoring).
So using national values reported by Pophive gives us extra information.
*We will use their values for the national level.*
(Generally, we prefer the source's reported values.)

Comparisons of Pophive-reported national values and Delphi-calculate national values for reference date of April 4 2026 (as of early-mid May 2026) show that numerators (flu, RSV, and COVID-related encounters) are higher in the Delphi calculation, which uses censored values.
However, the denominator (total encounters) is higher in the Pophive-reported values.
This suggests that for numerators, the mean of censored counts (raw counts < 10) is actually closer to 0 than to 5, the value with which censored values are replaced.
And for denominators, the mean of censored counts (raw counts < 10) is actually higher than 5.

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
-->

Data is already at the weekly level, so no reason to smooth.

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

Because we think the data is a convenience sample (includes whichever health facilities opted in to reporting, e.g.) and likely not fully drawn by population-representativeness, aggregate proportions.

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

Default (COVID-19, RSV, Influenza) = 3 sets.
Each set includes proportion, std err, age groups associated with that pathogen.

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

Epic/Cosmos by Pophive (COVID-19, RSV, Influenza) Emergency Department Visits

(Name approved by Pophive folks)


### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

pophive_cosmos.[covid_prop_ed, covid_stderr_ed, rsv_prop_ed, rsv_stderr_ed, flu_prop_ed, flu_stderr_ed]
