# tx/san_antonio_respiratory

San Antonio Metropolitan Health District (Metro Health), respiratory illnesses dashboard, linked from
[Health data and statistics](https://www.sa.gov/Directory/Departments/SAMHD/Reports-Statistics/Health-Data-Statistics)
(Power BI on `app.powerbigov.us`). The pipeline reads whole tables of the report's data model over
plain HTTP (`fiftystate.common.powerbi_http`, no browser) and archives the responses unmodified.

**The figures are for Bexar County, not the city of San Antonio.** The report says so throughout:
"respiratory illnesses circulating Bexar County", "the percentage of visits in Bexar County that were
for ILI", "local hospitals in Bexar County", "sentinel providers are recruited throughout Bexar
County". Everything local is loaded at `county` `48029`.

| Frame | Model table | Geography, period | Canonical measures |
|---|---|---|---|
| `ed_visits` | `ESSENCE` | county, week, since 2019-10-05 (COVID-19 since 2020-02-08) | `covid_ed_visits_pct`, `flu_ed_visits_pct`, `rsv_ed_visits_pct` |
| `hospital_labs` | `Hospital Data (2)` | county, week, since 2019-10-05 (COVID-19 since 2020-03-14) | `covid_test_positivity_pct`, `flu_test_positivity_pct`, `rsv_test_positivity_pct` |
| `flu_types` | `Hospital Data` | county, week, current season only | `flu_a_unsubtyped_`, `flu_a_h1n1_`, `flu_a_h3n2_`, `flu_b_positive_test_count` |
| `sentinel` | `Sentinel` | county, week, current season only | `flu_a_sentinel_positive_test_count`, `flu_b_sentinel_positive_test_count`, `flu_sentinel_test_positivity_pct` |
| `ili` | `ILINet` | county, week, since 2020-10-03 | `ili_visits_pct` |
| `texas_ili` | `Texas ILI` | `state` `tx`, week, current season only | `ili_visits_pct` |

Weekly rows have `reference_time` the Saturday ending the CDC week (the report's own text box reads
"MMWR Week 47, 11/22/2026 - 11/28/2026" for the rows dated 2026-11-28). Every percentage is published
as a fraction and multiplied by 100. The department uploads a new week 6 to 11 days after it ends,
on no fixed weekday (the eight uploads of this season fell on three Fridays, two Wednesdays, a
Tuesday and two Mondays) and states none, so `update_weekday` is not set.

What the department says about each (from the report's "Data Sources & Information" page):

- **Emergency department visits:** "obtained by querying the ICD10 Discharge Diagnosis fields
  utilizing the Texas Syndromic Surveillance System (TxS2)", with the queries CDC Respiratory Syncytial
  Virus DD v1, CDC COVID-Specific DD v1 and CDC Influenza DD v1; shown "as a percent of all emergency
  department visits". These are diagnosed visits, not symptom-based ILI or CLI.
- **Hospital laboratories (the weekly summary and positivity charts):** "laboratory data from local
  hospitals and the Centers for Disease Control and Prevention (CDC) National Respiratory and Enteric
  Virus Surveillance System (NREVSS). Local hospitals in Bexar County participate voluntarily and
  report the number of tests given and the number of positive tests." The "About" text also names
  urgent cares.
- **Sentinel providers:** "providers in Bexar County that are recruited to submit flu test results
  from their facility and/or to submit specimens for testing to Metro Health's public health
  laboratory."
- **ILI:** visits to health care providers that "voluntarily report this information to the CDC U.S.
  Outpatient Influenza-like Illness Surveillance Network (ILINet). The data is presented as the
  percentage of visits in Bexar County that were for ILI." ILI is "fever with a temperature of
  ≥ 100°F and a cough and/or sore throat". The Texas line's source is not stated; its baseline "was
  provided by the Texas Department of State Health Services".

## Decisions and open questions

- **A week can be in a table more than once.** The tables are appended to at each upload (each row
  carries an `upload_time`), and a corrected week is uploaded again without removing the first
  attempt. The row uploaded last is loaded. Seen so far: ED visits for 2024-10-26 and 2025-03-01,
  whose first uploads were not fractions at all (1.64, 6.30) and were corrected within the hour;
  hospital positivity for 2025-03-01, revised a week later (COVID-19 7.3% to 5.7%). The report's
  charts sum the duplicates, so for those weeks the chart is wrong and will not match what is
  loaded.
- **A percentage outside 0 to 1 fails the run** rather than loading: it would mean the newest upload
  of a week is one of those mistakes.
- **COVID-19 hospital positivity before 2020-03-14 is not loaded.** The table has it as 0 for every
  week from October 2019: nothing to test for, not a measured 0%. Flu and RSV positivity of 0 (mostly
  in 2020 and 2021) is loaded as published; the notes say nothing about suppression.
- **`flu_a_h3n2_positive_test_count` is 0 in every week of the 2026-27 season so far**, beside
  hundreds of flu A positives "not subtyped". Loaded as published; it more likely means the hospitals
  do not report H3N2 separately than that none was found. A guess.
- **Sentinel figures for the week ending 2026-11-28 (293 flu A, 14 flu B) repeat those of
  2026-11-07 exactly**, with a different percentage. Loaded as published; possibly an upstream copy
  error.
- **`sentinel` in the names** keeps the sentinel providers' flu tests apart from the hospital
  laboratories', which have the plain names. That `percent_positive` is positives over tests is a
  guess from its chart ("Number of Positive Tests" beside a percentage line); the notes do not define
  it. Neither table publishes the number of tests.
- **Whose ED visits is not stated:** visits to emergency departments in Bexar County, or visits by
  Bexar County residents. Nor is the number of hospitals, laboratories or ILINet providers.
- **Not independent measurements:** the ED series come from the state's syndromic system (which feeds
  NSSP), the hospital laboratory series include NREVSS, and both ILI series are ILINet.
- **Not loaded:**
  - `ESSENCE age` and `ILINet age` (ED visits and ILI visits by five age groups, shown by month). They
    have no week column: each upload adds rows labelled only with a month, some covering one week,
    some several, some a week split over two months, and a few with a wrong denominator (a `total`
    of 31). The percentage the chart shows is a measure whose formula is not in the public model.
    Since October 2026 the COVID-19 and flu rows of one upload do add up to that week's all-ages
    percentage, so a weekly series by age could be rebuilt by matching upload dates; not done,
    because nothing in the source says that is what the rows are. RSV rows are missing for some age
    groups in most uploads.
  - `Summary` (this week against last week, with a trend word and a season-to-date percentage):
    derived from the tables loaded.
  - `Texas ILI`.`bexar_baseline` and `texas_baseline` (4.46% and 4.65% this season): thresholds, one
    constant per season.
  - `Hospital Data`.`Percentage of Flu`: the same number as `flu_test_positivity_pct`.
  - `Last Updated Date`: one date, the day of the latest upload.
- **`report_time` is the time of the pull.** Each row's `upload_time` is the department's own upload
  time and could serve as a publication time later.
- **History for the current-season tables exists only in our own pulls**: `Hospital Data`,
  `Sentinel` and `Texas ILI` hold the current season and presumably start over each October.
- A week still in progress is dropped.
