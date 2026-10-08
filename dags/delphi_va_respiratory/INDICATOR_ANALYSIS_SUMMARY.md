# Design choices for VA Respiratory

Technical specifications for ingesting and processing the Department of Veterans Affairs (VA) Seasonal Disease Review data.

### Short description of raw data

The data is sourced from the VA's automated biosurveillance system via the VA Access to Care portal (accessible at [accesstocare.va.gov](https://www.accesstocare.va.gov/Healthcare/SeasonalDiseaseReview)). It summarizes annual seasonal cases and vaccination data for patients tested at VA facilities. [The portal updates multiple times a day.](https://www.accesstocare.va.gov/Healthcare/SeasonalDiseaseReview#:~:text=The%20data%20represented%20here%20are%20updated%20from%20our%20automated%20biosurveillance%20system%20multiple%20times%20a%20day.)

The pipeline scrapes two CSV datasets at different geographic granularities:
- `SeasonalReviewCases.csv` reports cumulative case counts of respiratory pathogens at the facility level, covering individual VA Health Care Systems.
- `SeasonalReviewVaccines.csv` reports cumulative vaccination counts at the state level (under a column named `Facility` containing two-letter state/territory abbreviations).

### Publishing restrictions

The dataset is published by the U.S. Department of Veterans Affairs and is in the public domain. There are no restrictions on publishing these data, and they can be made available publicly to all users without API key restrictions.

- To protect veteran privacy, all cumulative counts below 11 are suppressed in the raw data and represented as the string `< 11`.
- The portal displays convalescent cases, active cases and death cases, but these are not published in a CSV or JSON format on the webpage. Consequently, the pipeline does not currently ingest them.
- Since the VA portal only displays a limited set of active files from the past few days and lacks an archive of previous reports, going back in time to backfill historical data is difficult.


### Values

> **Cases publish as a cumulative season-to-date signal, not raw daily counts. Vaccine cumulative counts are seasonal (`ThisSeasonCount`) for flu and COVID-19, published as `{pathogen}_vaccines_season_cumulative`. RSV additionally publishes `rsv_vaccines_lifetime_cumulative` (`AnySeasonCount`).**

The reference date is parsed from the date prefix of the scraped filename (such as `2026-06-16_SeasonalReviewCases.csv`).

Columns provided in `SeasonalReviewCases.csv`:

| Column | Data Type | Meaning | Processing/Transformation |
| --- | --- | --- | --- |
| `Pathogen` | String | Pathogen name (Flu, RSV, Seasonal COVID) | Lowercased, mapped to standard identifiers (`flu`, `rsv`, `covid`) |
| `Facility` | String | VA Health Care System name (e.g., `Albany, NY HCS`) | Resolved to state and county FIPS using the mapping dictionary |
| `TotalCaseCount` | String/Int | Cumulative cases from the start of the current respiratory virus season | Suppressed (`< 11`) and non-numeric values are parsed to `NULL`. |

Columns provided in `SeasonalReviewVaccines.csv`:

| Column | Data Type | Meaning | Processing/Transformation |
| --- | --- | --- | --- |
| `Vaccine` | String | Vaccine type (Covid, Flu, RSV) | Lowercased, mapped to standard identifiers (`covid`, `flu`, `rsv`) |
| `Facility` | String | Two-letter state or territory code (e.g., `AK`, `PR`, `PH`, `Other`) | Lowercased for standard states and territories. Note that vaccinations are reported directly at the state level. |
| `ThisSeasonCount` | String/Int | Cumulative vaccinations in current season | Suppressed (`< 11`) and non-numeric values are parsed to `NULL` (same `fill_method` handling as cases). Published as `{pathogen}_vaccines_season_cumulative` for every pathogen (including `rsv_vaccines_season_cumulative` for RSV). |
| `AnySeasonCount` | Int | Cumulative vaccinations since tracking began | Published as `rsv_vaccines_lifetime_cumulative` for RSV only. |

Our initial thought is to publish daily counts.
However, cases are being reported on the reference day when the case was confirmed (e.g. a lab test came back positive).
This is different than other healthcare-derived signals we report, where cases are reported on the date when the person sought medical care.
Therefore, it's possible that cases are _reported_ a very long time after the illness happened.
This means publishing the data as a cumulative signal may be more accurate.

**Decision** We will mirror the cumulative signal.
We will also derive the daily differences and report as rates per 100k enrolled veterans, but clarify in the documentation that reports can be a long time after the care was sought.
This will be 7dav rather than raw (because many of these values will be small and not particularly useful at daily raw level. Also potentially quite noisy).

For vaccines, daily diffs don't make sense.
We'll only report vaccinations as cumulative counts (mirrored, as before), but also calculate cumulative vaccination rates.
All vaccines will be reported as seasonal cumulative (ending June 30. Official flu season starts epiweek 40, early October, but flu activity and vaccinations actually start before that).

RSV vaccination is only given once ever per person/lifetime, so we normally think of it as a cumulative rate across all time.
However, for this dataset, we would only be able to report cumulative vaccination rate since the start of the dataset, so we won't capture individuals who already received the vaccination.
To make the RSV vaccination rates more standard, we will also report them across seasons (meaning how many people were vaccinated this year).

#### Normalization

> **We normalize by VHA enrollment, not the general veteran population, to compute rates per 100,000 enrolled veterans.**

Although the general population of veterans is around 20 million, the VHA patient base is more precisely tracked by VHA enrollment. We use the [VHA Enrollees by County dataset](https://www.data.va.gov/dataset/FY2015-VHA-Enrollees-by-County/yrqn-8ty6/about_data) as a denominator to normalize absolute counts, obtaining rates per 100,000 enrolled veterans.

#### Revisions

Data is only kept for the last month of reference dates, so we won't be able to see revisions that happen outside of that window.
A file of a given name (ascribed to a given reference date) can be revised after it is initially published, with the revised values saved under the same name.

We may find that revisions are more common during the respiratory season, when there are more cases.
The source also says that the data is updated multiple times a day, but we haven't seen more than one distinct value per day outside the oscillation described below.

Measured over 52 reference dates (2026-05-20-2026-07-10), 7 dates (13%) were revised, and every one of them has exactly two distinct content variants that it flips between, with one date alternating across 74 separate fetches. The two variants differ by ±1 to ±4 cases.

To keep that flip-flop from re-uploading on every poll, the ingestion pipeline only stores a file for a reference date if its content differs from the last `N_DEDUP_FILES` (4) versions already stored for that date

### Uncertainty

> **We calculate the 90% confidence interval for all rate signals using the Wilson score interval, stored as `ci_lower`/`ci_upper` columns in the long table.**

VA only returns absolute counts in the raw data. Since we normalize these counts using VHA enrollment to obtain rates per 100,000 enrolled veterans, we can calculate and publish corresponding uncertainty metrics. The enrolled population of a facility or region is treated as a sample whose observed case count reflects some underlying, unobserved probability of infection for that place and time window, which is what lets us bound that probability with a confidence interval instead of just reporting a bare rate.

Following the design established in the [sleepcycle pipeline](https://github.com/cmu-delphi/epidata-etl/tree/ds/sleep-dp), we will calculate the 90% confidence interval for all rate signals using the [Wilson score interval](https://en.wikipedia.org/wiki/Binomial_proportion_confidence_interval#Wilson_score_interval), calculated on the proportion (0 to 1) and scaled to per-100,000. It holds up well for small counts near zero.

Instead of defining the confidence bounds as separate parallel indicators, we will store them as columns directly in the long table schema (`ci_lower` and `ci_upper` alongside the point estimate `value`).

Note. The Wilson interval implicitly assumes a prior centered at 50%, which doesn't fit low-incidence respiratory data where true rates sit far below that. A planned revision moves to either an uninformative/uniform prior (pure frequentist) or an empirical Beta prior fit to each signal's historical baseline rate.



### Temporal granularity

> **Each value is a season-to-date cumulative count (Oct 1–Sep 30) reported daily.**

Each reported value represents the cumulative count of cases or vaccines administered from the start of the current respiratory virus season (October 1st - September 30th) up to the report date. This information is reported daily.

Data is supposed to be reported multiple times a day, but the ingestion pipeline has currently picked up only one report per reference day (which occurs around 10:30 PM EST). This may be because we are late in the season and there are not many updates.

The source only displays the cumulative totals, so any adjustments or delayed reports are automatically folded into the latest daily cumulative counts.

### Geolevels and geoaggregation

> **Case counts are disaggregated from VA facility catchments down to counties (weighted by VHA enrollee population), then re-aggregated up through the standard crosswalk to state, MSA, HHS region, census region, census division, and nation. Vaccines skip disaggregation and aggregate directly from the state level.**

VA hospitals draw patients across county borders, so rates rely on VA-defined catchment areas rather than jurisdictional boundaries. Each facility's catchment roughly approximates a Voronoi cell of the counties nearest to it.

Case counts in `SeasonalReviewCases.csv` are reported at the individual VA facility level. Most facility names contain standard state abbreviations, but 17 facilities have regional or state-based names (such as `Central Alabama HCS` or `Montana HCS`) that cannot be parsed systematically, but manually.

Rather than mapping each facility to a single representative county, this pipeline disaggregates case counts across all counties in its catchment region. This intermediate, unpublished county-level step is weighted by the VHA-enrolled veteran population, creating fractional county-level counts. The standard crosswalk then aggregates these county counts to the state, MSA, HHS region, census region, census division, and national levels. County-level counts are not published. This is necesary because multiple catchments cross state lines. Using this county-to-MSA mapping introduces the assumption that urban and rural areas within the same catchment behave similarly.

Vaccination counts, already reported at the state level in the raw data, skip this disaggregation step entirely and aggregate straight from state to HHS region, census region, census division, and nation. There's no MSA or facility grain for vaccines, since the source never reports below the state level.

Two facilities (`Long Beach, CA HCS` and `New York Harbor HCS`) have no catchment polygon of their own, so the spatial join can't place them the way it places every facility that does own a polygon. Instead of folding their cases into a neighbour, the `fips_va_facility` crosswalk hand-assigns each the counties that cover them. Long Beach gets Los Angeles and Orange (`06037`, `06059`), and New York Harbor gets New York/Manhattan and Kings/Brooklyn (`36061`, `36047`). Each co-located facility publishes separately at `va_facility` grain with its own per-100k denominator.

#### State coverage

The vaccine file carries 54 codes: all 50 states, plus `DC`, `PR`, `PH`, and `Other`. No US state is missing. 

At the facility (cases) level, all 50 states plus `DC` and `PR` appear across 139 facilities; the states that don't show up as a `XX HCS` suffix (CT, MT, NE, NJ, NM) are instead served by regionally-named facilities (`Connecticut HCS`, `Montana HCS`, `Nebraska-W Iowa HCS`, `New Jersey HCS`, `New Mexico HCS`).

The `PH` code is the Philippines, and `Other` collects counts not attributable to a specific state. Both are non-US-state codes and are filtered out during geoaggregation.

#### Hospitalization coverage

VA respiratory hospitalizations are reported across 120 locations. These hospital sites represent a subset of the 139 catchment facilities used for general case reporting.

#### Missing and suppressed data

> **Suppressed and non-reporting values are approximated as 0, which is fine for rate signals (missing areas simply drop out of the weighted average) but not for cumulative totals.**

Suppressed cells (`< 11`) are treated as valid, just imprecise, data points rather than missing ones. They're approximated as 0 rather than dropped. Because a suppressed count is genuinely small, replacing it with 0 barely moves a facility's own case count or its per-100k rate.

The same zero-fill applies when a facility or county doesn't report at all for a given date. For rate signals, that effectively drops the missing area out of the weighted rate, on the implicit assumption that a non-reporting area's underlying rate looks like the areas that did report.

That same zero-fill would be misleading for cumulative counts: quietly rolling up a partial set of counties or facilities produces a total that looks complete but reads too low, with no signal that anything's missing. So higher-level cumulative totals are only published for a reference date when every underlying location has reported for it.

### Smoothing

> **We apply a rolling 7-day average to daily incidence to smooth over reporting irregularities like weekend lags and artificial spikes.**

To handle reporting irregularities, such as weekend lags and artificial spikes, we apply a rolling 7-day average to the daily incidence.

The daily incidence is the difference between successive cumulative snapshots, and the 7-day average is the trailing mean of those daily values. 

#### Deflated snapshots

> **The deflation guard zeroes a dip that fully recovers the next day and folds it into that day's delta. Season-boundary deltas (Sep 30 → Oct 1) are treated as that day's own count rather than a diff. Published cumulative values are never altered.**

Measured across 52 reference dates (2026-05-20-2026-07-10), 13% of reference dates carry a deflated snapshot where roughly three quarters of all series report a lower season-to-date count than the day before (for example, for Seasonal COVID in the Bedford, MA HCS it followed 67 -> 26 -> 68, recovering the next day). The guard zeroes the dip and folds it into the next day's delta, so that day gets `cum(X+1) - cum(X-1)` (68 - 67 = 1).

Also, since the counts restart, differencing Sep 30 -> Oct 1 would publish a large negative. In this implementation, we simply treat `delta(Oct 1)` as that day's own count.

The published cumulative data is unaffected, it is VA's raw snapshot for that reference date.

### Order of processing

Because each raw file carries a single reference date, a run cannot derive a daily difference from its own file alone. Rather than reading the previous date back out of the versioned store, each run stages a window of raw files and derives everything from that window. The run is therefore a pure function of the files it stages.

The sequence, for a run triggered by the file for reference date `X`:

1. Stage, for each reference date across `[X - 9, X + 6]`, its latest upload that is not newer than the triggering file's own upload and clean each into one table, cast counts to numeric values, and suppress counts under 11. Each staged file contributes its own `time_value`.
2. Difference successive cumulative snapshots into daily incidence, at facility grain. 
3. Disaggregate the facility-level daily counts into fractional county-level counts using the offline veteran enrollee weights, filter out non-standard geographic codes, and aggregate to states, MSAs, HHS regions, census regions, census divisions, and national levels.
4. Take the trailing 7-day average of the daily counts, then trim the warmup rows the window needed but this run does not publish.
5. Normalize the aggregated counts by VHA enrollment to calculate rates per 100,000 enrolled veterans, and calculate the 90% Wilson score confidence interval bounds for each rate signal.

The window reaches forward as well as back so that revising an old reference date also repairs the later 7-day averages that depend on its cumulative. 

The versioning issue is the date of the file's S3 upload timestamp; same-day uploads share one version.

### Indicator sets

> **We create one indicator set per pathogen (COVID-19, influenza, RSV), each containing that pathogen's case and vaccination signals together, rather than splitting by data type.**


### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

TODO

### Source and indicator names for API

Proposed source name:
- `va_respiratory`

Proposed indicator names:
For each pathogen (`covid`, `flu`, or `rsv`), we publish the following indicator combinations:

- Cases:
  - `{pathogen}_cases_cumulative`. Raw cumulative counts of cases from the start of the season.
  - `{pathogen}_cases_per_100k_7dav`. Rolling 7-day average of daily incident cases, normalized to rates per 100,000 VHA-enrolled veterans.
- Vaccinations, every pathogen:
  - `{pathogen}_vaccines_season_cumulative`. Raw cumulative counts of vaccinations administered, season-to-date.
  - `{pathogen}_vaccines_season_cumulative_per_100k`. The same season cumulative normalized to a per-100,000 VHA-enrolled-veteran rate.
- Vaccinations, RSV only:
  - `rsv_vaccines_lifetime_cumulative`. Cumulative since tracking began.
  - `rsv_vaccines_lifetime_cumulative_per_100k`. That lifetime cumulative normalized to a per-100,000 rate.
