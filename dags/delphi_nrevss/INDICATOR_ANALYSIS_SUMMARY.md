# Design choices for NREVSS

### Short description of raw data
<!--
What is the format of the raw data?
Where do we fetch it from?
What observations do we get?
etc
-->

[The dataset](https://data.cdc.gov/Laboratory-Surveillance/Percent-positivity-of-respiratory-viruses-by-nucle/rgnm-fkqb/about_data) contains aggregate counts of positive and total NAATs (nucleic acid amplification tests) tests reported to NREVSS since July 6, 2019.
Data is collected from more than 450 participating public health and clinical laboratories in all 50 states, the District of Columbia, Puerto Rico, and the U.S. Virgin Islands.

These data are reported weekly on a voluntary basis.
Laboratories do not report demographic data through NREVSS.
Testing practices vary, and the number of participating laboratories changes from year to year.
All data are provisional and subject to change.

Data is reported for pathogens:

- Adenovirus
- HCOV
- HMPV
- PIV
- RSV
- RV/EV
- SARS-COV-2
- (not inflenza)

All pathogens are reported at the nation and HHS levels.

State-level reporting is handled differently than HHS and nation-level data.
Only RSV and SARS-COV-2 are available at the state level.
For state-level RSV and SARS-COV-2, total tests and percent positivity are only reported as 3-week _centered_ rolling averages.
Number of positive tests are only reported as 5-week _trailing_ rolling averages.

This dataset does not publish any influenza data, even though the NREVSS project collects it and displays it in [their dashboard](https://www.cdc.gov/nrevss/php/dashboard/index.html).
NREVSS flu data is reported through [the FluView dashboard](https://gis.cdc.gov/grasp/fluview/fluportaldashboard.html) only.

The NREVSS project collects both clinical and public health lab data.
The clinical data includes separate flu A/B counts, and public health lab data includes counts by flu subtype.
The NREVSS dashboard and backend Socrata dataset only include clinical data.
The public health lab data, which is only composed of samples that have tested positive for a pathogen and are sent for further analysis, is only available through the FluView dashboard.

### Publishing restrictions
<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

This is considered a ["government works"](https://www.usa.gov/government-works) of the federal government (CDC), according to the NREVSS dashboard page, and is therefore public domain.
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

The source publishes total test and positive test counts, and percent positivity, not individual-level data.
Data are available at the **national** and **HHS regional** levels for all pathogens;
**state-level** data are shared only for RSV and SARS-CoV-2 (prior two years only).

Data is reported for pathogens:

- Adenovirus
- HCOV
- HMPV
- PIV
- RSV
- RV/EV
- SARS-COV-2
- (not inflenza)

Percent positivity is a surveillance metric used to monitor respiratory virus activity over time and by area.
Percent positivity is calculated by dividing the number of positive NAAT results by the total number of NAATs performed, then multiplying by 100 [(number of positive NAAT results / total number of NAATs performed) x 100].

Nation and HHS-level data are available at a weekly resolution.

State-level reporting is different.
Only RSV and SARS-COV-2 are available at the state level.
For state-level RSV and SARS-COV-2, total tests and percent positivity are reported as 3-week _centered_ rolling averages (i.e. includes observations from the specified week, and the weeks immediately preceding and following it).
The 3-week centered moving average released for the latest date naturally doesn't have access to data for the following week, so in this case the "3"-week average uses only 2 datapoints, those for the current and the previous weeks.
This is odd.

For state-level RSV and SARS-COV-2, number of positive tests are reported as 5-week _trailing_ rolling averages (i.e., includes data from the 4 previous weeks and the current week).
This is in accordance with the [recommendations for assessing RSV trends by detections](https://academic.oup.com/jid/article/216/3/345/3860464).

**Note**: 1-week and smoothed (3-week or 5-week moving average) are never available for the same location-reference date key.

To protect confidentiality, counts of positive tests (numerators) between 1-4 and their corresponding total test counts (denominators) are suppressed and reported by the source as "\*".
Note that the meaning of suppression for numerators and denominators is different; numerators are small values, but denominators are suppressed by association, regardless of how large their values are.
The data that are unavailable (not suppressed) are shown as ".".

**Note** `Percent_pos` is reported even when the raw counts are censored.
We will report these.

| Column | Data Type | Meaning | Output Column | Notes |
| --- | --- | --- | --- |--- |
| `Mmwrweek_end` | datetime (`MM/DD/YYYY hh:mm:ss AM`) | End date of the MMWR (epi) week for this observation | `time_value` | Renamed to `time_value`                                                                                         |
| `Level` | string | Geographic type or HHS region: `National`, `Region 1`-`Region 10`, or "State" | `Level` | derived into `geo_type` and `geo_value` <br/> (ie`'Region%' → 'hhs'`, `'State' → 'state'`, `'National' → 'nation'`) |
| `State` | string | State name (populated for state-level rows; blank for national/regional), formatted as capitalized 2-letter postal codes | `State` | derived into  `geo_value`; <br/> ie state lowercased                                                            |
| `Tests` | integer | Total NAAT tests performed for this pathogen/subtype in this week and geography. Not available at the state level. | `Tests` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                                                  |
| `Detections` | integer | Total positive NAAT detections. Not available at the state level. | `Detections` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                            |
| `Tests_3wma` | float | 3-week moving average of `Tests`. Used only at the state level. Only available for RSV and SARS-COV-2. | `Tests_3wma` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                            |
| `Detections_5wma` | float | 5-week moving average of `Detections`. Used only at the state level. | `Detections_5wma` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                       |
| `Percent_Pos_3wma` | float | 3-week moving average of `Percent_pos`. Used only at the state level. | `Percent_Pos_3wma` | Sentinel values `'.'` or `'*'` coerced to NULL; not used                                                        |
| `Percent_pos` | float | Percent positivity = (Detections / Tests) × 100; published even when raw counts are suppressed. Not available at the state level. | `Percent_pos` | Sentinel values `'.'` or `'*'` coerced to NULL;<br/> used in build signal                                                                  |
| `Subtype` | string | Pathogen subtype (e.g., `229E`, `HKU1`, `PIV 1`-`PIV 4`, `Combined Type`; blank or `NaN` for some pathogens). Only provided for human parainfluenza (HPIV) and human coronavirus | `Subtype` | No change                                                                                                       |
| `Pathogen` | string | Pathogen name: `Adenovirus`, `HCOV`, `HMPV`, `PIV`, `RSV`, `RV/EV`, `SARS-CoV-2` (+ influenza when present) | `Pathogen` | No change; <br/>used in build signal                                                                            |
| `Posted` | datetime | Date the record was posted/last updated | `Posted` | No change                                                                                                       |

We will report all viruses.
We will report denominator (total test counts) and percentages.
TODO Still want denominators? Moved to preferring std errs or confidence intervals.
Percentages will be mirrored as calculated by NREVSS, keeping the range [0, 100].

For state data, we want to estimate underlying weekly values instead of reporting the provided 3-week/5-week moving average values.
We will store the 3-week and 5-week moving averages but _not report_ them.
See below for calculation details.

`Subtype` column will be ignored (not used in production) _but_ we will save it in the backups we keep.
Also, for viruses with subtypes provided (only for HPIV and human coronavirus), we need to filter to the subtype labelled "combined".
We don't need to aggregate subtypes to calculate a "combined" value, it's already provided.

The NREVSS project apparently also collects flu type-specific data (for A/B and subtypes H1N1, etc).
However, the flu type data is not available in the Socrata endpoint we're using for this pipeline.
It _is_ available from the [FluView dashboard](https://gis.cdc.gov/grasp/fluview/fluportaldashboard.html), which we scrape in [our old FluView pipeline](https://cmu-delphi.github.io/delphi-epidata/api/fluview.html).
In the past we did scrape the type-specific data, although it's currently out of date (latest data from Aug 2020).
We are interested in publishing this data, but due to data access differences will be a separate pipeline from this Socrata-based pipeline.

Pathogen is provided by source as a key column, not in field names.
We will pivot on pathogen so that we end up with a set of value columns for each virus (`covid_tests`, `covid_pct_positive`, etc).

_Note:_ "Data from ... the District of Columbia, Puerto Rico, and the U.S. Virgin Islands are included."
TODO Check coding for these -- we want to include them at the state level.

#### Revisions

"Reporting is less complete for the past 1 week, and more complete (>90%) for the period 2 weeks earlier.
Data can be updated for up to 2 years after the initial reporting week."

Comparing two recent report dates (2026 June 12 vs June 18), we see O(1) revisions to counts going back at least 6 months.
We see O(10) revisions to counts going back 3 months, although percent positivity is fairly stable after a week.
Revisions to percent positivity within the first week of a value first being reported change the value O(0.01)-O(0.10) (TODO forgot if this is decimal scale or % scale).

#### Backing out weekly values from 3-week moving averages

Both the 3-week and 5-week moving averages are odd, the 3-week for being centered and the 5-week for the window size (3 weeks is more standard).

If the source had no revisions, we could back out single-week values for total tests by subtracting the 2-value 3wma (for date `t` released on date `t`) and the 3-value 3wma (for date `t` released on date `t+1`) reported in contiguous weeks for the same location-reference date key.
However, the data _has_ revisions, small ones going back several months and larger ones going back several weeks, over a longer period than the size of the smoothing window.

That means that we can't simply subtract the 2-value "3-week" moving average from the 3-value 3-week moving average reported the following week, since the 3-value version will also have changes to the estimate due to revisions to the 2 underlying weekly observations that are shared.
Instead, every report date, we need to solve a system of equations for the complete history (deconvolution).

The system is `avg(x_1, x_2, x_3) = val_2`, `avg(x_2, x_3, x_4) = val_3`, ..., `avg(x_n-2, x_n-1, x_n) = val_n-1`, and `avg(x_n-1, x_n) = val_n`.
It has `n` unknowns (`x_1` through `x_n`), but only `n-1` known values (`val_2` through `val_n`).
That means there is one free parameter.
To make the system solvable, we will assume that `x_1 = x_2`.
This is a reasonable assumption, since epidemiological trends are relatively smooth, but does introduce some error.

We could make a slightly fancier guess, e.g. for a given state, assume that the relationship is `x_1 = m*x_2` where `m` is the factor that `x_1'` and `x_2'` differ in the HHS region containing that state.
This would probably reduce the error somewhat but requires some analysis to decide the value of the parameter `m`, which also depends on location and time of year, plus support storage and reading in of location/time of year-specific params.
The basic assumption is much easier, but we can revisit this if we want.

We will use this approach to derive estimates of underlying weekly values for total tests and percent positive tests.
Using total tests and percent positivity, we _can_ calculate positive tests if we want, but aren't planning to report positive tests.

#### How to report suppressed values?

Sentinel values `'.'` or `'*'` are coerced to NULL.
We will tag these with particular missingness codes (for missingness and low-count censoring) in an auxiliary table.
Then during processing/use, we can replace tagged values with some reasonable guess if desired.

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

We should calculate and report standard error for percentages.
We also want to include sample size (denominator) as an additional field.

### Temporal granularity
<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

- **Period covered per row:** Generally one MMWR epidemiological week (Sunday-Saturday, 7 days).
- **Temporal anchor:** `Mmwrweek_end` gives the last day (Saturday) of the epi week.
- **Publication cadence:** Weekly; data graphs on the NREVSS site are updated weekly.
- **Coverage start:** July 6, 2019.

National and HHS are weekly.
State is only provided by the source as a 3-week moving average and 5-week moving average.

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

We add census regions and census divisions by aggregating the state weekly values
up through the geomapper (`run_geomap`, count-like sum), publishing `tests` and a
`pct_positive` recomputed from the summed counts — mirroring the state level.

### Privacy and censoring

<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

None needed.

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

TODO check that we can turn state values into their national values. are they summing counts?

I think we prefer to sum counts (but fill_ave and fill_zero makes this not matter).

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

* Mmwrweek_end -> time_value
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
