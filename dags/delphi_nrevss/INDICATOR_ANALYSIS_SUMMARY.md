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

> **Meeting decision (Sep 28, 2026)**
>
> - All source-reported signals (`tests`, `positive_tests`, `pct_positive`, `tests_3wav`, `pct_positive_3wav`, `positive_tests_5wav`) and the derived weekly percent positivity estimate (`pct_positive_est`) are public.
> - The derived weekly test count estimate at the state level (`tests_est`) is documented in the catalog, but access is available upon request rather than public. This respects CDC's choice to suppress raw state test counts.

Server-side blocking of restricted signals isn't available yet, so the pipeline still computes `tests_est` (it's needed to aggregate `pct_positive_est` to census geos) but drops it before the long table, so it isn't published. The list lives in `RESTRICTED_SIGNALS` in `utils/constants.py`.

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

**Note**: Temporal smoothing depends on geographic level. National and HHS regional data include only raw one-week values. State data includes only smoothed moving averages (three-week centered averages for `Tests` and `Percent_pos`, and five-week trailing averages for `Detections`). This holds in current data, but the pipeline should not depend on it.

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
| `Subtype` | string | Pathogen subtype (e.g., `229E`, `HKU1`, `PIV 1`-`PIV 4`, `Combined Type`; blank or `NaN` for some pathogens). Only provided for human parainfluenza (HPIV) and human coronavirus | `Subtype` | Rows other than `Combined Type` dropped at normalization (they carry only `Percent_pos`)                          |
| `Pathogen` | string | Pathogen name: `Adenovirus`, `HCOV`, `HMPV`, `PIV`, `RSV`, `RV/EV`, `SARS-CoV-2` (+ influenza when present) | `Pathogen` | No change; <br/>used in build signal                                                                            |
| `Posted` | datetime | Date the record was posted/last updated | `Posted` | No change                                                                                                       |

We will report all viruses.
We will report denominators (total test counts) and percentages.

> **Meeting decision (Sep 28, 2026)**
>
> We want to report denominators. Delphi acts as a mirror and revision archive for this dataset.
> Percentages will be mirrored as calculated by NREVSS, keeping the range [0, 100].

> **Meeting decision (Sep 28, 2026)**
>
> Publish both the source moving averages and derived weekly estimates:
>
> - Mirror the source-reported three-week centered moving averages and five-week trailing moving average at the state level.
> - Publish derived weekly estimates under separate indicator names, leaving the raw state columns NULL as reported by CDC.

For pathogen subtypes, filter `Subtype` to "Combined Type" for HPIV and human coronavirus, leaving it NULL for other pathogens. Raw snapshots preserve all subtype data. Adding individual subtypes is deferred as a future task pending feedback from Jules on external demand. 

> Jule's response: It will only be important to a very particular sub-group of people (research-types) --- imo, it would be cool to have, but would not functionally change usage all that much (and the people who are interested likely would send an email to ask about it anyway).

Influenza data is not published in this Socrata endpoint. Flu surveillance is reported through CDC's FluView / Respiratory Labs dashboard and maintained in a separate pipeline.

Pathogen is provided by source as a key column, not in field names.
We will pivot on pathogen so that we end up with a set of value columns for each virus (`covid_tests`, `covid_pct_positive`, etc).

_Note:_ "Data from ... the District of Columbia, Puerto Rico, and the U.S. Virgin Islands are included."
TODO Check coding for these -- we want to include them at the state level.

#### Revisions

"Reporting is less complete for the past 1 week, and more complete (>90%) for the period 2 weeks earlier.
Data can be updated for up to 2 years after the initial reporting week."

Comparing two recent report dates (2026 June 12 vs June 18), we see O(1) revisions to counts going back at least 6 months.
We see O(10) revisions to counts going back 3 months, although percent positivity is fairly stable after a week.

> **Meeting decision (Sep 28, 2026)**
>
> Although revisions after several months are typically minor, we will retain the full 2-year revision window on every ingestion run because the geographic volume for NREVSS is modest (national, HHS, and state).

#### Backing out weekly values from 3-week moving averages

Both the 3-week and 5-week moving averages are odd, the 3-week for being centered and the 5-week for the window size (3 weeks is more standard).

If the source had no revisions, we could back out single-week values for total tests by subtracting the 2-value 3wma (for date `t` released on date `t`) and the 3-value 3wma (for date `t` released on date `t+1`) reported in contiguous weeks for the same location-reference date key.
However, because data revisions occur over multiple weeks and months, the shared historical values change between releases.
Instead, every report date, we solve a linear system over the reported time series using smoothing assumptions.

> **Meeting decision (Sep 28, 2026)**
>
> This process must be framed strictly as an estimate (or approximation) derived under smoothing assumptions. We are not attempting to circumvent CDC suppression, but providing a smoothed mathematical approximation that aligns with published moving averages for downstream modeling.

##### Implementation notes

- The terminal run ends at the latest reported week, where CDC computes a 2-value average (current + previous week). This makes the system invertible with one boundary condition. Then, we assume $x_1 = x_2$ (the earliest two weekly values in the run are equal).

- Bounded runs separated by suppressed or missing weeks are full 3-week centered averages. We solve these by assuming constant endpoint conditions ($x_{k-1} = x_k = x_{k+1}$), yielding well-conditioned linear system solved via matrix inversion.

> **Meeting decision (Sep 28, 2026)**
>
> We should solve all runs regardless of length using "smoothing assumptions". Derived estimates are published under distinct indicator names ending in `_est`.

Each report date is solved from scratch. State series cover a rolling 105-week window, so the date where the $x_1 = x_2$ assumption is used moves forward one week per release rather than staying fixed. Missing (`'.'`) weeks stay NULL, except that a run fills the week just outside it when the gap is at least two weeks wide. A one-week gap stays NULL because both neighboring runs would claim it.

Censored (`'*'`) weeks of `tests_3wma` are filled before solving. Each censored span is interpolated log-linearly between the nearest reported weeks on either side. Spans with a reported week on only one side stay NULL, and spans are never bridged across missing weeks or date gaps. The filled values are only an input to the estimate.

#### How to report suppressed values?

Sentinel values `'.'` or `'*'` are coerced to NULL.
To protect privacy, CDC suppresses numerators between 1-4 and denominators by association.

In the Sep 28 meeting, Roni noted that when counts are censored, approximating them with a threshold midpoint for aggregation, but true missing data should not be assumed to be 0. Later, we decided to follow a fill method of either `ave` or `zero` (since removed in favour of `ave` only; see docs/DERIVED.md).

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

> **Meeting decision (Sep 28, 2026)**
>
> We will not report standard errors or confidence intervals for percentages or counts. Sample size and numerator are published directly whenever unsuppressed by the source.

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
- State level for RSV and SARS-CoV-2 only (prior 2 years); all 50 states + DC + Puerto Rico + U.S. Virgin Islands; this only includes moving averages (3-week centered for tests and percent positivity, 5-week trailing for positive tests).

State level data are only included when two or more labs report SARS-COV-2 testing data for at least 30 of the previous 52 weeks with an average of 10 tests per week.

We add census regions and divisions from the state values through the geomapper (`run_geomap`).

- `tests_est`, `pct_positive_est` is summed state estimates
- `tests_3wav`, `positive_tests_5wav` sums of CDC's state averages
- `pct_positive_3wav` is population-weighted averaged

Each is published with both fills (`zero`, `ave`), except `pct_positive_3wav`, which only has `ave` (zero-filling a rate counts a missing state as 0%).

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

National and HHS regional data are provided directly by CDC as 1-week counts and percentages.
State data are provided directly by CDC as moving averages (for RSV and SARS-CoV-2 only).
Census regions (4) and Census divisions (9) are aggregated up from the state weekly values via the shared geomapper (`run_geomap`, count-like sum), summing `tests_est` and recomputing `pct_positive_est` from the summed counts (`sum(positive_tests_est) / sum(tests_est) * 100`, with `positive_tests_est = tests_est * pct_positive_est / 100` per state). Census geos get the estimate signals (`tests_est`, `pct_positive_est`), since the state inputs are themselves estimates, plus straight sums of CDC's state count averages (`tests_3wav`, `positive_tests_5wav`) and a population-weighted `pct_positive_3wav` (`ave` fill only).

#### Pipeline order

1. **Pull** (`pull_nrevss_from_s3`): Raw CSV ingested from S3 into a staging table (`nrevss_{source_date}`).
2. **Normalize** (`normalize_table`): Cast and clean columns, derive `geo_type` and `geo_value`, coerce sentinel values (`'.'`, `'*'`) to NULL. Output: `nrevss_norm_{source_date}`.
3. **Smooth & Estimate** (`calculate_3wma_positive`):
   - Compute a 3-week moving average of `Detections` → `positive_tests_3wav` for national and HHS regions.
   - Estimate state-level weekly values  from the 3-week centered moving averages using smoothing assumptions (`derive_weekly_from_3wma`).
4. **Census Aggregation** (`geomap_census`): Aggregate state weekly estimates up to Census regions (4) and divisions (9) via `run_geomap` (count-like sum), recomputing percent positivity from the summed counts, and insert into `processed_table_name`.
5. **Insert signals** (`process_signal_tasks`): Fan out across all signal columns; insert rows into the long-format output table (`nrevss_long_{source_date}`).
6. **Version** (`make_versioning_tasks`): Compute delta versioning against the previous version table.
7. **Cleanup**: Drop temporary staging tables.

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

Default

Pathogen (and pathogen subtype) are provided as key columns, not in field names.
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

Source name: `nrevss`

#### Column names

* `Mmwrweek_end` -> `time_value`
* `Posted` -> tracked for pipeline versioning
* `Level` -> `geo_type` and `geo_value` for national (`nation`/`us`) and HHS regions (`hhs`/`1`-`10`)
* `State` -> `geo_value` for states (`state`/postal code lowercased)
* `Pathogen` -> prefix to signal names:
	* Adenovirus -> `adv`
	* HCOV -> `hcov`
	* HMPV -> `hmpv`
	* PIV -> `hpiv` (adding "h" for "human", standard nomenclature)
	* RSV -> `rsv`
	* EV/RV -> `evrv`
	* SARS-COV-2 -> `covid`
	* (influenza not present in this dataset; handled by FluView / Respiratory Labs)
* `Subtype` -> ignore for now

Source-reported signals:
* `Tests` -> `_{pathogen}_tests` (National, HHS)
* `Detections` -> `_{pathogen}_positive_tests` (National, HHS)
* `Percent_pos` -> `_{pathogen}_pct_positive` (National, HHS)
* `Tests_3wma` -> `_{pathogen}_tests_3wav` (CDC 3wma centered; State)
* `Detections_5wma` -> `_{pathogen}_positive_tests_5wav` (CDC 5wma trailing; State)
* `Percent_Pos_3wma` -> `_{pathogen}_pct_positive_3wav` (CDC 3wma centered; State)

Delphi-derived signals:
* `positive_tests_3wav` -> `_{pathogen}_positive_tests_3wav` (from Detections; National, HHS)
* `tests_est` -> `_{pathogen}_tests_est` (weekly estimate derived via smoothing assumptions; State, Census; available upon request)
* `pct_positive_est` -> `_{pathogen}_pct_positive_est` (weekly estimate derived via smoothing assumptions; State, Census; public access)

Example signal set for COVID-19 (`covid`):
* `covid_tests` (National, HHS)
* `covid_positive_tests` (National, HHS)
* `covid_positive_tests_3wav` (National, HHS)
* `covid_pct_positive` (National, HHS)
* `covid_tests_3wav` (State, Census)
* `covid_positive_tests_5wav` (State, Census)
* `covid_pct_positive_3wav` (State, Census)
* `covid_tests_est` (State, Census; restricted access)
* `covid_pct_positive_est` (State, Census; public)
