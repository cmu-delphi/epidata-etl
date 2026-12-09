# ca/santa_clara_respiratory

Santa Clara County Public Health Department, [respiratory virus data dashboard](https://publichealth.santaclaracounty.gov/health-information/health-data/respiratory-virus-data)
(Power BI on `app.powerbigov.us`; report link in `pipeline.py`). The pipeline reads whole tables of the
report's data model over plain HTTP (`fiftystate.common.powerbi_http`, no browser) and archives the
responses unmodified. The raw parts are named by frame, not by model table, because one table name
(`update_date (5) - ed/hosp`) contains a `/`.

| Frame | Model table | Canonical measures | Geography, time step |
|---|---|---|---|
| `ed_visits` | `ED` | `covid_`, `flu_`, `rsv_ed_visits_count`, `ed_visit_count`, `covid_`, `flu_`, `rsv_ed_visits_pct` | county `06085`, week |
| `ed_visits_by_age` | `ED_by_age` | the same, with `stratum` `age=0-4`, `5-17`, `18-44`, `45-64`, `65+`, `unknown` | county, week |
| `hospitalizations` | `Hosp` | `covid_`, `flu_`, `rsv_hosp_admission_count` | county, week |
| `hospitalizations_by_age` | `Hosp_by_age` | the same, by age as above | county, week |
| `covid_wastewater` | `Covid_ww` | `covid_wastewater_ratio`, `covid_trimmed_7day_avg_wastewater_ratio`, `covid_wastewater_level` | `wastewater_site`, day |
| `flu_rsv_wastewater` | `FluRSV_ww` | `flu_a_`, `flu_b_`, `rsv_wastewater_ratio`; `flu_a_`, `flu_b_`, `rsv_trimmed_5day_avg_wastewater_ratio`; `flu_a_`, `flu_b_`, `rsv_wastewater_level` | `wastewater_site`, day |
| `covid_deaths` | `death_date` | `covid_death_count` | county, day |
| `death_update`, `ed_hosp_update` | `update_date (5) --death update date`, `update_date (5) - ed/hosp` | none; they set where the series are cut (below) | |

The report doesn't name the origin of any series, and its text boxes have no technical notes. The
county's page that embeds it returns a Cloudflare block page to scripted requests, so its notes
weren't read. The pipeline never requests that page.

What the report's chart titles say:

- **ED:** "Percent of respiratory virus diagnoses in Emergency Department Visits": visits with a
  COVID-19, influenza or RSV diagnosis, and `Total_ED_Visit` as the denominator.
- **Hospitalizations:** "Number of respiratory virus diagnoses in hospitalizations".
- **Wastewater:** "Concentration of COVID in Wastewater Samples", plotted by "Date of Sample
  Collection" for four sewersheds (San Jose, Palo Alto, Sunnyvale, Gilroy), with High/Medium/Low
  bands. Sewershed names are kept as the `geo`.
- **Deaths:** "Number of COVID Deaths", charted by "Week of Death", with "Cumulative COVID Deaths".

## Time

- **ED and hospitalizations** are MMWR weeks: `week` is `YYYY-WW`, `week_start_date` the Sunday.
  `reference_time` is that Sunday + 6. The dashboard labels a week by its Sunday. Its tooltip for Sunday,
  November 29, 2026 (COVID 0.5%, flu 3.1%, RSV 0.2%) is our week ending 2026-12-05.
- The ED table also holds the week in progress at the update. On the 2026-12-07 update that was a
  single day, 3,364 visits against about 22,000 in a full week, and the dashboard plots it. Weekly
  rows are kept only if they end before the ED/hospital update date (`update_date (5) - ed/hosp`).
  `drop_in_progress_weeks` alone would let that partial week through on a run from Saturday on.
- **Wastewater** is daily by sample date, with each plant sampled most days, back to 2020.
- **Deaths:** the model has one row per date of death with at least one death. Its rows sum to the
  dashboard's cumulative total (3,397 on 2026-12-07). We load days and fill days with no row as 0, from
  the first death (2020-02-06) to the day before the death update date. The dashboard charts weeks of
  Monday to Sunday, labelled by the Sunday (`week_end_date`), which doesn't match MMWR weeks. So daily
  rows are loaded and the weeks are left to the reader. The 7 deaths shown for the week of Sunday,
  September 27, 2026 equal our sum over September 21-27.

## Checked against the dashboard (pull of 2026-12-09)

- ED, week ending 2026-12-05: COVID 0.5%, flu 3.1%, RSV 0.2%, the same as the dashboard.
- Hospitalizations, week ending 2026-12-05: COVID 16, flu 81, RSV 6. Week ending 2026-01-03, shown
  as December 28, 2025: COVID 20, flu 84, RSV 21. Both match.
- COVID wastewater levels, latest day: San Jose and Palo Alto High, Sunnyvale and Gilroy Medium,
  the same as the dashboard's "Current COVID wastewater concentrations".
- Deaths: the cumulative total and one weekly bar match (see Time above).

## Decisions and open questions

- **Hospitalizations are named `_hosp_admission_count`, which is a guess.** The report says only
  "number of respiratory virus diagnoses in hospitalizations" per week. The numbers (566 COVID-19 in
  the first week of 2021) are too small to be a weekly sum of daily censuses. They can't rule out a
  single-day census or count, though. They may also count stays with the diagnosis anywhere on the
  record, not only as the reason for admission. Origin unknown. Hospital and ED data like this often come from NHSN and NSSP,
  so these may not be independent of federal sources.
- **The ED combined series** ("COVID-19/Influenza/RSV", count and percent) isn't loaded. It is the sum
  of the three and isn't an all-respiratory measure. The duplicate fraction columns (`% of COVID-19_`
  etc.) aren't loaded either.
- **ED percentages:** the county table's `% of …` columns are 0-100 with one decimal and are loaded as
  they are. The by-age table's columns of the same name are fractions with three decimals and are
  multiplied by 100. A week with no ED visits at all in a group gets a null percentage, not 0.
- **Wastewater units are assumed.** The values (about 1e-6 to 1e-4) and the model's column names
  (`N_PMMoV`, `Influenza_A_PMMoV`) point to target gene copies divided by PMMoV copies, so the measures
  are `_wastewater_ratio`, as in `los_angeles_respwatch`. `…_trimmed_7day_avg_…` (COVID-19) and
  `…_trimmed_5day_avg_…` (flu, RSV) are the model's trimmed moving averages per plant, the line the
  dashboard plots. The trimming isn't documented. Zeros are frequent for flu B and RSV and are kept
  as published. They read as non-detects, not as missing samples. Flu and RSV sample values are blank
  for the early years.
- **Wastewater levels** come from `N_levels_concentration_new` (COVID-19) and `*_levels_final` (flu,
  RSV), which are Low/Medium/High in `value_text`. The model holds the cut-offs as 33rd and 66th
  percentiles over the past 365 days (`SCC_33rd_past365`, `flua_33rd_past365`, …). Neither the cut-offs
  nor the older `N_levels_concentration_old` are loaded.
- **Days without deaths are filled as 0.** Recent days will fill in as deaths are certified, so the last
  weeks of `covid_death_count` rise in later pulls. These deaths are probably the same data as the
  county's Medical Examiner COVID-19 deaths dataset on Socrata (a guess; not compared).
- **Not loaded (in the model, stale):** `Lab data` (Stanford, PAMF and Valley lab flu tests and
  positives, pediatric flu and RSV deaths) and `%ILI`, `%ILI (2)` (ILI share of ED visits by season).
  They cover the 2023-24 season only, ending May 2024. `death_tbl` holds monthly pediatric deaths for
  the same season.
- **Not loaded (in the model, not weekly surveillance):** vaccination uptake (`covid_vac_by_vacdt*`,
  `flu_by_*`, `rsv_by_*`, `utd23_vac_by_*`). These are cumulative shares of residents, by date or by
  demographic group. The death demographics (`death_age`, `death_race`, `death_gender`: all time and
  last 120 days) aren't loaded either.
- **Not loaded (other county feeds):** the Medical Examiner COVID-19 deaths dataset on Socrata, and
  the end-of-season PDF reports.
- Who is counted isn't stated: county residents, or visits to and admissions at the county's EDs and
  hospitals.
