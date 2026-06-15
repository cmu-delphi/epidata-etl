# Design choices for NREVSS

### Short description of raw data
<!--
What is the format of the raw data?
Where do we fetch it from?
What observations do we get?
etc
-->

The dataset contains aggregate counts of total NAATs (nucleic acid amplification tests) performed and positive detections reported to NREVSS since July 6, 2019.
Data is collected from more than 450 participating public health and clinical laboratories in all 50 states, the District of Columbia, Puerto Rico, and the U.S. Virgin Islands.

These data are reported weekly on a voluntary basis.
Laboratories do not report demographic data through NREVSS.
Testing practices vary, and the number of participating laboratories changes from year to year.
All data are provisional and subject to change.

State-level reporting is handled differently than HHS and nation-level data, and is only available for 3-week rolling windows.

### Publishing restrictions
<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

This is considered a ["government works"](https://www.usa.gov/government-works) of the federal government (CDC), according to the NREVSS dashboard page,  and is therefore public domain.
The NREVSS-derived datasets on healthdata.gov list different licenses.
The dataset we're using says license unset, but also "public access".
One of the 5 NREVSS-derived sources says public domain.

We'll conclude that it's public domain.

### Values
<!--
What columns are available (names, meaning, data types)?
Which do we want to mirror, and back up but not mirror?
What are the units of the raw data?
Which units to we want to keep vs transform (e.g. proportions to percents, normalization)?
-->

The source publishes aggregate counts and percent positivity, not individual-level data.
 Data are available at the **national** and **HHS regional** levels for all pathogens;
**state-level** data are shared only for RSV and SARS-CoV-2 (prior two years only).

Percent positivity is a surveillance metric used to monitor respiratory virus activity over time and by area.
Percent positivity is calculated by dividing the number of positive NAAT results by the total number of NAATs performed, then multiplying by 100 [(number of positive NAAT results / total number of NAATs performed) x 100].

The state-level data are the moving average number of RSV and SARS-CoV-2 tests that were performed, and the moving average percent of those that were positive (positivity) during a 3-week period (i.e. the specified week, and the weeks immediately preceding and following it).
This is a centered, 3-week moving average, which is a little odd.

The state level detections (counts) displayed for RSV and SARS-CoV-2 are the 5-week moving average (i.e., the 4 previous and current weeks) in accordance with the [recommendations for assessing RSV trends by detections](https://academic.oup.com/jid/article/216/3/345/3860464).
For the 3-week and 5-week moving averages, the most recent reporting week is calculated using only the current and previous weeks, since data for the following week are not yet available.

To protect confidentiality, detections between 1-4 (and their corresponding test counts) are suppressed and shown as "\*".
The data that are unavailable (but not suppressed) are shown as ".".

*Note:* we will want to tag these with particular missingness codes in an auxiliary table.

| Column | Data Type | Meaning | Output Column | Notes |
| --- | --- | --- | --- |--- |
| `Mmwrweek_end` | datetime (`MM/DD/YYYY hh:mm:ss AM`) | End date of the MMWR (epi) week for this observation | `time_value` | Renamed to `time_value`                                                                                         |
| `Level` | string | Geographic level / region: `National`, `Region 1`-`Region 10`, or state name | `Level` | derived into `geo_type` and `geo_value` <br/> (ie`'Region%' → 'hhs'`, `'State' → 'state'`, `'National' → 'nation'`) |
| `State` | string | State name (populated for state-level rows; blank for national/regional) | `State` | derived into  `geo_value`; <br/> ie state lowercased                                                            |
| `Tests` | integer | Total NAAT tests performed for this pathogen/subtype in this week and geography | `Tests` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                                                  |
| `Detections` | integer | Total positive NAAT detections | `Detections` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                            |
| `Tests_3wma` | float | 3-week moving average of `Tests`; not provided at the state level | `Tests_3wma` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                            |
| `Detections_5wma` | float | 5-week moving average of `Detections` | `Detections_5wma` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                       |
| `Percent_Pos_3wma` | float | 3-week moving average of `Percent_pos` | `Percent_Pos_3wma` | Sentinel values `'.'` or `'*'` coerced to NULL; not used                                                        |
| `Percent_pos` | float | Percent positivity = (Detections / Tests) × 100; published even when raw counts are suppressed | `Percent_pos` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                                                  |
| `Subtype` | string | Pathogen subtype (e.g., `229E`, `HKU1`, `PIV 1`-`PIV 4`, `Combined Type`; blank or `NaN` for some pathogens). Only provided for HPIV and human coronavirus | `Subtype` | No change                                                                                                       |
| `Pathogen` | string | Pathogen name: `Adenovirus`, `HCOV`, `HMPV`, `PIV`, `RSV`, `RV/EV`, `SARS-CoV-2` (+ influenza when present) | `Pathogen` | No change; <br/>used in build signal                                                                            |
| `Posted` | datetime | Date the record was posted/last updated | `Posted` | No change                                                                                                       |

We will report numerator, denominator, percentages as 3 separate signals.
Percentages will be mirrored as calculated by NREVSS, keeping the range [0, 100].

We will report all viruses (Adenovirus, HCOV, HMPV, PIV, RSV, RV/EV, SARS-COV-2).
We will store but _not report_ the 5-week moving average (since it's a non-standard smoothing window); we prefer 3-week moving average.

The field `Percent_Pos_3wma` is provider for all geo levels, but `Tests_3wma` is not.
We want to recreate 3-week moving avgerage detections at the state level using `Tests`.

`Subtype` column will be ignored (not used in production) _but_ we will save it in the backups we keep.
Also, for viruses with subtypes provided (only for HPIV and human coronavirus), we need to filter to the subtype labelled "combined".
We don't need to aggregate subtypes to calculate a "combined" value, it's already provided.

Pathogen is provided as a key column, not in field names.
We will pivot on pathogen so that we end up with a set of value columns for each virus (`covid_tests`, `covid_pct_positive`, etc).

_Note:_ "Data from ... the District of Columbia, Puerto Rico, and the U.S. Virgin Islands are included."
TODO Check coding for these -- we want to include them at the state level.

TODO check that we can re-derive 3- and 5-week moving averages and have them match the provided values
TODO check that 3-week total number of tests summed across states equal national values, and perform other reasonable sanity checks.
TODO do we really want 3-week moving average and 5-week moving average? sounds like they're centered averages, which is weird.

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

Sentinel values `'.'` or `'*'` are coerced to NULL.
We will tag these with particular missingness codes (for missingness and low-count censoring) in an auxiliary table.

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

We should calculate and report standard error for percentages.
TODO We may also want to include sample size (denominator) as an additional descriptive field.

### Temporal granularity
<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

- **Period covered per row:** One MMWR epidemiological week (Friday-Saturday, 7 days).
- **Temporal anchor:** `Mmwrweek_end` gives the last day (Saturday) of the epi week.
- **Publication cadence:** Weekly; data graphs on the NREVSS site are updated weekly.
- **Reporting completeness:** Reporting is less complete for the most recent 1 week; data are more complete (>90%) for the period 2 weeks prior. Data can be revised for up to 2 years after the initial reporting week.
- **Coverage start:** July 6, 2019.

National and HHS are weekly.
State is only 3-week moving average.

### Geolevels and geoaggregation
<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

**Reported by source:**

- National (1 row per week × pathogen/subtype)
- HHS Regions 1-10 (10 rows per week × pathogen/subtype)
- State level for RSV and SARS-CoV-2 only (prior 2 years); all 50 states + DC + Puerto Rico + U.S. Virgin Islands; this only includes 3-week moving averages.

State level data are only included when two or more labs report SARS-COV-2 testing data for at least 30 of the previous 52 weeks with an average of 10 tests per week.

TODO We should add census divisions.

### Smoothing
<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
-->

Data is already at the weekly level, so no reason to smooth.
We are also mirroring the provided 3-week moving averages.

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

N/A since we're not doing any smoothing or geoaggregation in this pipeline.

#### Pipeline order

1. **Pull** (`pull_nrevss_from_s3`): Raw CSV ingested from S3 into a staging table (`nrevss_{source_date}`).
2. **Normalize** (`normalize_table`): Cast and clean columns, derive `geo_type` and `geo_value`, coerce sentinel values (`'.'`, `'*'`) to NULL. Output: `nrevss_norm_{source_date}`.
3. **Smooth** (`calculate_3wma_positive`): Compute a 3-week moving average of `Detections` → `positive_tests_3wav`. Results joined back to the normalized table. Output: `nrevss_processed_{source_date}`.
4. **Insert signals** (`process_signal_tasks`): Fan out across all signal columns; insert rows into the long-format output table (`nrevss_long_{source_date}`).
5. **Version** (`make_versioning_tasks`): Versioning
6. **Cleanup**: Drop temporary staging tables.

No geo-aggregation is performed in this pipeline — data arrives pre-aggregated at national, HHS region, and state levels from the source.

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

Default

Pathogen (and pathogen subytpe) are provided as key columns, not in field names.
We are ignoring pathogen subtype (for now) and pivoting on pathogen so that we end up with a set of value columns for each virus (`covid_tests`, `covid_pct_positive`, etc).

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

TODO by Roni

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

...


Source name: `nrevss`

#### Column names

* Mmwrweek_end -> time value TODO
* Posted -> version TODO
* Level -> geo value for national and HHS regions (listed separately)
* State -> geo value for states only
* Pathogen -> prefixes to signal names
	* Adenovirus -> adv
	* HCOV -> hcov
	* HMPV -> hmpv
	* PIV -> hpiv (adding "h" for "human". HPIV is the more standard name)
	* RSV -> rsv
	* EV/RV -> evrv
	* SARS-COV-2 -> covid
	* influenza -> flu
* Subtype -> (ignore for now)
* Tests -> `\_tests` (base name)
* Detections -> `\_positive_tests` (base name)
* Percent_pos -> `\_pct_positive` (base name)
* Tests_3wma -> `\_tests_3wav` (base name)
* Detections_5wma -> (ignore for now)
* Detections_3wma -> `\_positive_tests_3wav` (calculate ourselves)
* Percent_Pos_3wma -> `\_pct_positive_3wav` (base name)

Virus abbreviation is used as a prefix, so for covid columns, we end up with...
	* `covid_tests`
	* `covid_positive_tests`
	* `covid_positive_tests_3wav`
	* `covid_pct_positive`
	* `covid_pct_positive_3wav`
