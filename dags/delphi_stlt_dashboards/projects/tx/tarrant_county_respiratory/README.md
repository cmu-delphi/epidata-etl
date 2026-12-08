# tx/tarrant_county_respiratory

Tarrant County Public Health, [respiratory illness dashboard](https://www.tarrantcountytx.gov/en/public-health/public-health-administration/health-data-and-information/infectious-disease/respiratory-diseases.html)
(Power BI on `app.powerbigov.us`). The page embeds two reports built on copies of one data model;
the pipeline reads the first. It asks for whole tables over plain HTTP
(`fiftystate.common.powerbi_http`, no browser) and archives the responses unmodified.

| Frame | Model table | Geography, period | Canonical measures |
|---|---|---|---|
| `ed_daily` | `Overall` | county `48439`, day, since 2019-09-29 | `cli_`, `ili_`, `rsv_ed_visit_count`; `cli_`, `ili_`, `rsv_ed_visits_pct`; `ed_visit_count` (all visits) |
| `flu_tests` | `Influenza_all_test_data` | county, week, since December 2024 | `flu_rapid_test_count`, `flu_a_`/`flu_b_positive_rapid_test_count`, `flu_a_`/`flu_b_rapid_test_positivity_pct` |
| `nrevss` | `All_NERVSS_Combo_new` | `state_region` `Dallas-Fort Worth`, week, since July 2021 | `<p>_test_count`, `<p>_positive_test_count`, `<p>_test_positivity_pct` for `rsv`, `adenovirus`, `hmpv`, `rhino_enterovirus` |

Percentages are published as fractions and multiplied by 100. Weekly rows have `reference_time` the
Saturday ending the week.

What the county says (from the report's "About the data" text):

- **CLI / ILI / RSV:** COVID-19-like, influenza-like and RSV-like illness visits to emergency
  departments in Tarrant County, found by ESSENCE from chief complaints and discharge diagnosis
  codes. Source: Tarrant County Public Health and NSSP.
- **Other pathogens (the NREVSS table):** Texas DSHS data "collected at designated Fort Worth and
  Dallas sites". It is regional, not the county, so it is loaded at `state_region`. Dallas County's
  dashboard shows the same series for the current season.
- "Data are refreshed and published on Mondays only. Due to reporting delays some data for the most
  recent week may be unavailable."

## Decisions and open questions

- **Counts are per day as published**, not the 7-day average (`7DayAvg`) or weekly average
  (`week_avg`) the charts draw. The newest days are probably incomplete.
- **CLI starts in February 2020**; before that the column is empty.
- **The flu test table counts rapid tests only**, hence `rapid` in the measure names. Its `Percent
  positives` columns are all zero upstream and are not loaded; `FLUA_PPOS` and `FLUB_PPOS` are. One
  row is mislabelled upstream (CDC week 53 beginning 2025-12-28 carries season 2026-2027); rows are
  keyed by the week-ending date, so the label does not matter.
- **`Dallas-Fort Worth` is our own label** for the NREVSS region.
- **Not loaded yet:**
  - the `… HKG` tables ("participating facilities", a different facility set than the ED tables;
    which facilities is not stated);
  - `CV19_Case_data_<season>` (daily COVID-19 deaths by date of death; the newest table, 24-25,
    has data only into 2024, and cases stop after 22-23);
  - `demos` (ED visits by age, sex and race per season), `School Data` (absences and nurse visits),
    `Activity levels_new` (ILI by quadrant of the county and an activity level), `Influenza
    Baseline`;
  - the per-season `ILI_`, `CLI_`, `RSV_<season>` tables, which repeat `Overall`.
- **`report_time` is the time of the pull.** The model's `Date Updated` table holds the county's own
  update date.
- A week still in progress is dropped.
