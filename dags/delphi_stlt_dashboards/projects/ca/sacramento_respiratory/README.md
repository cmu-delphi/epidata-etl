# ca/sacramento_respiratory

Sacramento County Public Health,
[Respiratory Virus Diseases dashboard](https://dhs.saccounty.gov/us/en/public-health/performance-and-insights/results-and-data/respiratory-virus-diseases-dashboard.html)
(Power BI on `app.powerbigov.us`, file "Respiratory Virus Diseases Dashboard 2026-2027.pbix"). The
pipeline reads whole tables of the report's data model over plain HTTP
(`fiftystate.common.powerbi_http`, no browser), plus one measure, and archives the responses
unmodified. The dashboard says it updates on Fridays; the model was last refreshed 2026-12-04.

| Model table | Canonical measures | Geography | County's stated source |
|---|---|---|---|
| `SyS COVID`, `SyS Flu`, `SyS RSV` | `covid_`, `flu_`, `rsv_ed_visits_pct` | county `06067` | NSSP (ESSENCE) |
| `SyS All` ("Pan-Respiratory ICD10") | `all_respiratory_visits_pct` | county `06067` | NSSP (ESSENCE) |
| `SyS COVID Age`, `SyS RSV Age` | `covid_`, `rsv_ed_visits_pct`, `covid_`, `rsv_ed_visits_count`, `ed_visit_count`, by age | county `06067` | NSSP (ESSENCE) |
| `SyS Flu Age` | `flu_visits_pct`, `flu_visits_count`, by age | county `06067` | NSSP (ESSENCE) |
| `WW Weekly` | `covid_`, `flu_a_`, `flu_b_`, `rsv_wastewater_ratio` | `wastewater_site` "Sacramento Regional Wastewater Treatment Plant" | WastewaterSCAN, via CDPH |
| `NHSN` | `covid_`, `flu_`, `rsv_hosp_admission_count` | county `06067` | NHSN |
| measure `SyS All[End Date]` | (not loaded; the last ED week the dashboard shows) | | |

All rows are weekly. Every date in the model is a week **start** (Sunday; the charts' axes say
"Week Start Date"), so `reference_time` is that date plus six days.

| Series | Weeks loaded at the first pull (week ending) |
|---|---|
| ED visits, all ages, and wastewater | 2024-10-05 to 2026-11-28 |
| ED visits by age | 2026-10-10 to 2026-11-28 (this season only) |
| NHSN admissions | 2024-11-09 to 2026-11-28 |

Definitions, from the dashboard's notes:

- **ED visits:** "All eight emergency departments in Sacramento County contribute data … Visits
  include all persons seen at these facilities." So these are visits to Sacramento County EDs, not
  visits by county residents. Percent of visits by discharge diagnosis, by week. The ICD-10 codes are
  in each row's ESSENCE link (`timeSeriesData.details`): COVID-19 U07.1; flu J09, J10, J11; RSV B97.4,
  J12.1, J20.5, J21.0; pan-respiratory is all of them.
- **Wastewater:** samples from the Sacramento Regional Wastewater Treatment Plant (Sacramento
  Regional County Sanitation District, about 1.48 million people served per the sample metadata),
  tested by WastewaterSCAN (primary sludge, copies per gram dry weight). "Data are normalized using
  the pepper mild mottle virus (PMMov) x 1 million. Seven-day trimmed averages (average after removing
  highest and lowest values) are provided by week."
- **Hospitalizations:** NHSN, "the total number of new hospital admits who tested positive for the
  disease … by week", for hospitals in the county.

## Decisions and open questions

- **ED weeks stop where the dashboard stops.** The ESSENCE tables carry the week still in progress at
  refresh time (on 2026-12-04, the week starting 2026-11-29, with about three quarters of a normal
  week's visits) and zero or NaN placeholder rows to the end of the season. The dashboard hides both
  with the model's `End Date` measure (2026-11-22, a week start), so the pipeline fetches that
  measure and drops ED weeks after it. It is the one non-table query; it fails the run if empty.
- **Two ESSENCE queries are not ED-only.** The ESSENCE link of every row of `SyS All` and of
  `SyS Flu Age` lacks `hasBeenE=1`, which the COVID, flu and RSV all-ages queries and the COVID and
  RSV age queries have. Without it ESSENCE counts every encounter in the hospital data, not only ED
  visits; the flu age table's all-visit counts are 2-35% higher than the COVID and RSV tables' for the
  same week and age. Those two are therefore named `…_visits_…`, not `…_ed_visits_…`, although the
  dashboard calls them ED visits. The pipeline fails if a table's links change in this respect. The
  dashboard's choice looks unintended; confirm with the county before relying on the difference.
- **`ed_visit_count`** (all ED visits in an age group) is `allCount` from the COVID and RSV age
  tables, which agree; the flu age table's `allCount` (all encounters) is not loaded. Age "Unknown"
  (a few dozen visits a week) is not loaded. There is no all-ages count, only percentages.
- **Wastewater is loaded as the plain ratio** (the dashboard's number divided by 1,000,000), like the
  other sources' `_wastewater_ratio`. The dashboard's 79.34 for the week of 2026-11-22 is 7.934e-05
  here. Zeros are real non-detects (flu B most weeks, RSV and flu A in summer). The week in progress
  is a null row upstream and is dropped.
- **Not loaded:** the per-sample table `WW` (daily concentrations and PMMoV, 6 MB, about 800
  samples per target since 2024-09-27; the weekly averages are what the dashboard shows); `WW Manual`
  (one hand-entered week, 2026-11-01, within 0.01 of the computed average); `Activity Thresholds`
  (IT50/IT90/IT98 for the activity level, not a time series); the per-season measures and
  `PerChg …` week-on-week changes (derived); the activity level and trend arrows on the Overview
  page (measures inside visuals).
- **Upstream gap:** the week starting 2025-12-28 is missing from the COVID, flu and RSV ED tables
  (present in `SyS All`).
- **ED and hospital series overlap federal sources** (NSSP, NHSN) at county level; they are not
  independent measurements. RSV admissions are 0 or 1 a week through November 2026, as published.
- Two columns of `SyS COVID Age` (`ageGroup8_id`, `ageGroup8_display`) are always empty upstream,
  which validation flags yellow; they are not used.
- `report_time` is the pull time. The model's `LastRefreshTime` (from the report's
  `modelsAndExploration` call, 2026-12-04T16:14 at the first pull) would be a truer report time; the
  shared helper does not expose it yet.

Checked against the dashboard on 2026-12-09 by hovering chart points: COVID ED visits, week of
2026-11-22, 0.53%; COVID admissions 28 (week of 2026-11-22) and 71 (week of 2026-10-25); COVID
wastewater 79.34 (2026-11-22), 166.97 (2026-10-11) and 131.22 (2026-11-01). All matched.
