# Design choices for VHA Respiratory

Technical specifications for ingesting and processing Veterans Health Administration (VHA) Seasonal Disease Review data. We write VHA rather than VA throughout so the name can't be read as the state of Virginia.

### Short description of raw data

Data is sourced from the VHA Access to Care portal ([accesstocare.va.gov](https://www.accesstocare.va.gov/Healthcare/SeasonalDiseaseReview)). It summarizes seasonal respiratory lab-confirmed cases and vaccination counts for patients tested at VHA facilities.

The pipeline scrapes two CSV datasets:
- `SeasonalReviewCases.csv` reports cumulative lab-confirmed case counts at the VHA facility level.
- `SeasonalReviewVaccines.csv` reports cumulative vaccination counts at the state level.

### Publishing restrictions

The data is published by the US Department of Veterans Affairs and is in the public domain. There are no restrictions on publishing these data.

Cumulative counts below 11 are suppressed in the raw data as `< 11`. The portal webpage displays convalescent, active, and death cases, but does not provide them in downloadable files, so they are not ingested.

### Values

The reference date is parsed from the date prefix of the scraped filename (such as `2026-06-16_SeasonalReviewCases.csv`).

Columns provided in `SeasonalReviewCases.csv`:

| Column | Data Type | Meaning | Processing |
| --- | --- | --- | --- |
| `Pathogen` | string | Pathogen name (Flu, RSV, Seasonal COVID) | Lowercased and mapped to `flu`, `rsv`, `covid` |
| `Facility` | string | VHA health care system name (e.g. `Albany, NY HCS`) | Resolved to state and county FIPS |
| `TotalCaseCount` | string / integer | Cumulative lab-confirmed cases for current season | Censored (`< 11`) values imputed as 5; other non-numeric values parsed to null |

Columns provided in `SeasonalReviewVaccines.csv`:

| Column | Data Type | Meaning | Processing |
| --- | --- | --- | --- |
| `Vaccine` | string | Vaccine type (Covid, Flu, RSV) | Lowercased and mapped to `covid`, `flu`, `rsv` |
| `Facility` | string | Two-letter state or territory code | Lowercased |
| `ThisSeasonCount` | string / integer | Cumulative vaccinations in current season | Censored (`< 11`) values imputed as 5; other non-numeric values parsed to null |
| `AnySeasonCount` | integer | Cumulative vaccinations since tracking began | Used for RSV lifetime signal |

We publish cumulative season-to-date lab-confirmed case counts and derived 7-day average daily lab-confirmed case rates per 100,000 enrolled veterans. Daily counts are not published directly due to reporting lags and noise at the daily level.

For vaccinations, we publish seasonal cumulative counts and cumulative rates per 100,000 enrolled veterans for all pathogens. For RSV, we additionally publish lifetime cumulative counts and rates.

#### Normalization

We normalize counts by VHA enrollment rather than general veteran population, using the [VHA Enrollees by County dataset](https://www.data.va.gov/dataset/FY2015-VHA-Enrollees-by-County/yrqn-8ty6/about_data) to calculate rates per 100,000 enrolled veterans.

#### Revisions

The source portal overwrites files under the same name when updates occur and retains approximately one month of history.

Source files occasionally oscillate between two content variants that differ by a few lab-confirmed cases. To avoid redundant uploads, the ingestion pipeline only stores a new file for a reference date if its content differs from the last 4 stored versions for that date.

### Uncertainty

We calculate 90% Wilson score confidence intervals for all rate signals, stored as `ci_lower` and `ci_upper`. A negative rate, left by a drop in the cumulative count that the deflation guard could not absorb, is published without an interval.

### Temporal granularity

Values cover the respiratory season (October 1 through September 30) and are reported daily.

The source publishes cumulative totals, so delayed reports are incorporated into subsequent daily cumulative counts.

### Geolevels and geoaggregation

Lab-confirmed case counts are reported at the VHA facility catchment level (geo type `vha_catchment`). Catchments often cross state boundaries. To aggregate cases:
1. Facility counts are disaggregated to counties weighted by VHA enrollee population.
2. County-level counts are aggregated through the standard crosswalk to state, MSA, HHS region, census region, census division, and nation. Aggregated cumulative counts are rounded to integers. County-level counts are not published.

Vaccination counts are reported at the state level and aggregate directly to HHS region, census region, census division, and nation. Non-US codes (`PH` and `Other`) are excluded.

#### Missing and suppressed data

Censored values (`< 11`) are imputed as 5, the midpoint of 0 to 10. Any other non-numeric value is missing and stays missing: it publishes as an empty value with no confidence interval. When aggregating to larger geographies:

- Cumulative counts (cases and vaccinations) are the sum of the locations, published only when every underlying location has a value for that reference date. Missing locations are never imputed into a total.
- Rates (`*_cases_per_100k_7dav` and `*_vaccines_*_cumulative_per_100k`) fill a missing location with the enrollee-weighted average of the locations that did report. Dividing that filled count by the area's enrollees cancels the fill, so the rate equals the reporting locations' count divided by the reporting locations' enrollees.

### Smoothing

We apply a trailing 7-day average to daily incidence (the difference between successive cumulative snapshots) to smooth reporting noise and weekend lags.

#### Deflated snapshots

Raw cumulative snapshots occasionally drop for a single day before recovering. When a temporary dip occurs, the deflation guard sets the dip's delta to 0 and folds the difference into the following day. Vaccination rates get the same guard: a one-day dip in the cumulative count is replaced by the previous day's count before the rate is computed.

Published cumulative values remain unchanged.

### Order of processing

Cases and vaccinations are processed by separate, independent DAGs.

Each run stages a window of raw files around reference date `X` (`[X - 9, X + 9]` for cases) to compute daily differences and smoothed averages:

1. Clean and normalize staged files into a single table, casting counts and imputing censored values (`< 11`) as 5.
2. Compute daily incidence from successive cumulative snapshots at facility level.
3. Disaggregate facility daily counts to counties using enrollee weights, then aggregate to standard geographies (state, MSA, HHS region, census region, census division, nation).
4. Compute trailing 7-day averages on daily counts.
5. Normalize counts by VHA enrollment to obtain rates per 100,000 enrolled veterans and compute 90% Wilson score confidence intervals. Rates and interval bounds are stored to 4 decimals.

The versioning issue is the file's S3 upload timestamp, so each upload is its own version.

### Indicator sets

We define one indicator set per pathogen (COVID-19, influenza, RSV), grouping that pathogen's case and vaccination signals together.

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

TODO

### Source and indicator names for API

Source names: `vha_respiratory_cases` (case indicators) and `vha_respiratory_vaccinations` (vaccination indicators). Indicator names use "cases", as VHA does; sentence-length descriptions say "lab-confirmed cases".

#### Indicators

For each pathogen (`covid`, `flu`, `rsv`):
- Cases:
  - `{pathogen}_cases_cumulative`: cumulative season-to-date lab-confirmed cases
  - `{pathogen}_cases_per_100k_7dav`: 7-day average daily lab-confirmed case rate per 100,000 enrolled veterans
- Vaccinations:
  - `{pathogen}_vaccines_season_cumulative`: cumulative season-to-date vaccinations
  - `{pathogen}_vaccines_season_cumulative_per_100k`: cumulative season-to-date vaccination rate per 100,000 enrolled veterans

RSV only:
- `rsv_vaccines_lifetime_cumulative`: lifetime cumulative vaccinations
- `rsv_vaccines_lifetime_cumulative_per_100k`: lifetime cumulative vaccination rate per 100,000 enrolled veterans
