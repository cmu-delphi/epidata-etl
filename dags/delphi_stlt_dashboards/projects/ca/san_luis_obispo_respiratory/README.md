# ca/san_luis_obispo_respiratory

County of San Luis Obispo Public Health Department, [COVID-19, Influenza, and RSV Data](https://www.slocounty.ca.gov/covid-19/data).
The page embeds three Power BI reports on `app.powerbigov.us`, one per section (links in `pipeline.py`).
The pipeline reads one table of each report's data model over plain HTTP
(`fiftystate.common.powerbi_http`, no browser) and archives the responses unmodified. It never requests
the county's page. Raw parts are named by frame (`wastewater`, `wastewater_schema`, …) because two of
the models call their table `Sheet 1`.

| Frame | Report, model table | Canonical measures | Geography, time step |
|---|---|---|---|
| `wastewater` | "Wastewater - Respiratory Dashboard v2", `Sheet 1` | `covid_`, `flu_a_`, `rsv_wastewater_index` (one sample); `covid_`, `flu_a_`, `rsv_smoothed_wastewater_index` | `wastewater_site` (6), day of sample |
| `test_positivity` | "Test Positivity v2", `Sheet 1 (2)` | `covid_`, `flu_a_`, `rsv_test_positivity_pct` | county `06079`, day |
| `vaccinations` | "Vaccine Coverage", `Sheet 1` | `covid_`, `flu_vaccine_recipient_season_count`; `covid_`, `flu_vaccine_coverage_pct` | county, season |

The department names no data origin for any series. The page credits "a national wastewater program"
for the flu and RSV wastewater data and thanks the treatment sites.

## What the page says

- **Wastewater:** "The charts below show both the raw viral detections (points) and the calculated
  smoothed averages (lines)." Sites test for SARS-CoV-2, influenza and RSV. "Typically updated weekly on
  Fridays; however, individual sites may experience occasional reporting delays."
- **Test positivity:** "the number of positive results divided by the total number of tests performed for
  each virus", PCR and professional antigen tests only, no home tests. Updated weekly from October
  through April, monthly in summer.
- **Vaccinations:** "the number of SLO County residents who received at least one vaccine dose during
  and immediately before the respiratory virus season (the timeframe of September through April)". The
  percentages "reflect total SLO County population rather than eligible population". Updated monthly.
- FAQ: "Most graphs on this dashboard are updated weekly on Fridays", hence `update_weekday = 4`. The
  reports themselves said "Date Updated: 12/03/2026", a Thursday, when this was built.

## Geography and time

- **Wastewater sites** are the report's "Select Community" names, kept as the `geo`: Atascadero, Cambria,
  Los Osos, Paso Robles, San Luis Obispo, South County. `reference_time` is the collection date. Sites are
  sampled one to three times a week. History starts 2022-01-11 for Paso Robles and between August 2023
  and March 2024 for the others. The smoothed series stops two or three samples before the newest sample.
- **Test positivity** is one value per calendar day (`DtEpisode`, every day from 2023-09-01), for the
  county as a whole. The page doesn't say whether that is residents or tests done in the county.
- **Vaccinations** are one value per season (`time_type="season"`), from 2017-18 for flu and 2020-21 for
  COVID-19. `reference_time` is April 30 of the season's second year, the end of the page's
  September-through-April window; for the season in progress that date is in the future.

## Checked against the dashboard (pull of 2026-12-10)

- Test positivity tooltips: Monday, August 18, 2025: COVID 28%, Influenza A 0%, RSV 0%. Wednesday,
  September 23, 2026: 0%, 11%, 0%. The same in our rows. The chart tops out at 80%, our maximum.
- Vaccination table, "Percent": every season's value for both vaccines (COVID 50, 52, 23, 17, 14, 11;
  flu 24 to 29) matches.
- Wastewater **values could not be checked**: the chart has no value axis and its tooltip shows only the
  collection date. Positions were checked: for Atascadero the highest COVID point since January 2025 is
  on Tuesday, August 26, 2025 and the newest point on Tuesday, December 1, 2026, as in our rows.

## Decisions and open questions

- **Wastewater has no stated unit, so it is `_index`.** The report shows no axis, no unit and no method.
  Five sites have values around 0.0001 to 0.003, which looks like virus normalised to PMMoV (a guess).
  Paso Robles has values in the tens to hundreds, so it is in some other unit (also unknown). **Compare
  a site with its own history only, never with another site.** If the department confirms the units, the
  five sites would be `…_wastewater_ratio` and Paso Robles something else.
- **How the smoothed line is computed is not stated.** It isn't a plain centred mean or median of 3 or 5
  samples (tried on Atascadero). Loaded as published.
- **A wastewater 0** is published as 0 and loaded as 0. Whether that is "not detected" or "below a
  limit" is not stated. Flu A and RSV are 0 in about half of all samples.
- **A positivity 0** may be a day with tests and no positives, or a day with no tests at all: the model
  has a row for every day and no test counts. Daily values are coarse (0.11, 0.22, 0.25, …), which
  suggests few tests a day. Use a weekly average rather than single days. The denominators are not
  published, so that average can't be weighted.
- **Positivity is published as a fraction** (0.14) and loaded as a percentage (14). The pipeline raises
  if a value above 1 appears.
- **Only influenza A** has test positivity and wastewater series. Influenza B is not published.
- **`DtEpisode`** is loaded as the day of the test. The name suggests an episode date (often the earliest
  of onset, collection and report); the page doesn't define it.
- **The season in progress** (2026-27 at build time) has a vaccination count flagged "*Partial data for
  current season" and no percentage. The count is loaded; it grows through the season. The dashboard's
  percent chart and table stop at the last complete season.
- **"Percent Up to Date"** is the chart's title for what the page text defines as residents with at
  least one dose in the season, over total population. Loaded as `…_vaccine_coverage_pct`, published as
  whole numbers.
- **Stale sites.** The page said (December 2026) that the Cambria, South County and Atascadero contracts
  were paused on 9/14/2026, yet the model had samples for all three into late November. The City of San
  Luis Obispo's newest sample was 2026-11-18.
- **Not loaded:** the `Parameter` table of the wastewater and positivity models (the numbers 0 to 20, a
  report control, no data); the RSV immunisation totals, which are static text on the county's page
  (16,202 for 2023-24; 4,672 for 2024-25 through 2/20/2025) and "unlikely to be updated".
- **`report_time` is the pull time.** Each table carries "Date Updated: MM/DD/YYYY", a date without a
  time; it isn't used.
- **Hospitalisations, deaths and variants** are not on this page; it links to CDPH and CDC for them.
- **No cheap change check.** Each report's `modelsAndExploration` response has a `lastRefreshTime`, but
  it is one of the three setup requests of a pull and `fiftystate.common.change` has no Power BI helper,
  so the schedule is `daily`.

## Cost of one pull

12 requests to Microsoft's Power BI service for US government (`app.powerbigov.us` and its
`usgovcloudapi.net` API), none to the county's server: for each of the three reports, the report page,
`modelsAndExploration`, the model schema and one table query. About 0.87 MB before compression (0.45 MB
of it the wastewater table).
