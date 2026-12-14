# ca/los_angeles_respwatch

Los Angeles County Department of Public Health, [RESPWatch](http://publichealth.lacounty.gov/acd/respwatch/).
The page embeds seven Power BI reports (`app.powerbigov.us`). This pipeline reads the data models of
six of them over plain HTTP (`fiftystate.common.powerbi_http`, no browser): it asks for whole tables
rather than replaying each chart, and archives the responses unmodified.

The reports' models share many tables, in versions of different ages (the Hospitalizations model
still holds a 2023 laboratory table). Each frame is read from the report whose page section shows it.

| Frame | Report: table | Canonical measures |
|---|---|---|
| `lab_tests` | viruses: `Summary (2)` | `<v>_test_count`, `<v>_positive_test_count`, `<v>_test_positivity_pct`, `flu_a_positive_test_count`, `flu_b_positive_test_count` (this season) |
| `lab_tests_2023_24` | viruses: `Summary`, a frozen copy in this folder (below) | the same counts, not the positivity, for 2023-10-07 to 2024-09-28 |
| `lab_positivity_history` | viruses: `Past seasons` | `<v>_test_positivity_pct` (2016 to 2023) |
| `lab_positivity_by_season` | viruses: `Figure 2 Historic influenza (2)` | `<p>_test_positivity_pct` for the seasons between the two tables above |
| `wastewater`, `wastewater_history` | wastewater: `Table 1 (Master)`, `Past Seasons (2)` | `covid_`, `rsv_`, `flu_a_`, `flu_b_wastewater_ratio` |
| `ed_visits` | emergency: `Season V2` | `<p>_ed_visits_pct`, `ili_ed_visits_pct` |
| `hosp_census` | hospitalizations: `Total Hosp (3)` | `<p>_hosp_patient_count`, `<p>_icu_patient_count` |
| `hosp_admissions` | hospitalizations: `New Hosp (3)` | `<p>_hosp_admission_count` |
| `deaths` | mortality: `Death Counts` | `<p>_death_count` (this season) |
| `pic_deaths` | mortality: `PIC` | `pic_flu_`, `pic_pneumonia_`, `pic_covid_death_count`, `all_cause_death_count` (this season) |
| `pic_mortality` | mortality: `PIC Thresholds` | `pic_death_pct` (since 2020) |
| `misc` | MIS-C: `MIS-C` | `misc_case_count` (monthly, since 2020) |

`<p>` is `covid`, `flu` or `rsv`; `<v>` adds `rhino_enterovirus`, `parainfluenza`, `hmpv`,
`adenovirus` and `seasonal_coronavirus`. All rows are `county` `06037`. Weekly rows have
`reference_time` on the Saturday ending the MMWR week; MIS-C rows on the last day of the month.

## The 2023-24 laboratory counts

`Summary (2)` holds only the current season, so the test counts would start 2026-10-10. The viruses
model still holds an older table, `Summary`, with the same columns: 56 weeks, `End Date` 2023-09-09 to
2024-09-28, every count filled. No visual on the page uses it; it is a leftover the county could delete
at any time.

- **It is kept in this folder**, not downloaded: `viruses-summary-2023-09-09_2024-09-28.json` is the
  `querydata` response for the whole table (every visible column, the same query `fetch_tables` makes),
  fetched once on 2026-12-14 and kept byte for byte (39,165 bytes, sha256
  `891b60ea718dfcaeffd05f806159b949c98ecbe669a38229fec58deb01c91d45`). Every canonical file is a full
  snapshot, so these weeks have to be in each one; reading them from here adds no request to a pull.
- **Counts only.** It adds the 18 count measures (`<v>_test_count`, `<v>_positive_test_count`,
  `flu_a_`, `flu_b_positive_test_count`). Its positivity is not loaded: the long positivity series
  already covers that season, from the season-comparison table.
- **Checked against the published positivity.** Positives divided by tests, for flu, RSV and
  SARS-CoV-2, matched the published `<p>_test_positivity_pct` exactly (difference 0.0) in all 52 weeks
  from 2023-10-07. The run fails if that ever stops holding (more than 0.01 points apart, or a week
  missing from the published series).
- **Its first four weeks are left out.** 2023-09-09 to 2023-09-30 (MMWR weeks 36 to 39, the tail of the
  2022-23 season) disagree with the published positivity, which takes those weeks from `Past seasons`,
  by up to 2.5 points (SARS-CoV-2; RSV 1.6, flu 0.5); the season-comparison table gives a third set of
  values. Which is right is unknown, so no counts are loaded for them.
- **`Summary (2)` wins any overlap**, and where this season's table starts (`first_current`, which
  trims the positivity history) is still taken from `Summary (2)` alone.
- **There is a gap in the counts** from 2024-10-05 to 2026-10-03: neither table has those weeks. The
  positivity series has no such gap for flu, RSV and SARS-CoV-2.
- The run fails if the file's shape is not as described (columns, 56 distinct Saturdays from 2023-09-09
  to 2024-09-28, every count numeric). If the county ever edits the table, replace the file by hand.

## Decisions and open questions

The page's notes are at <http://publichealth.lacounty.gov/acd/respwatch/indexBody.htm> (read 2026-12-08).

- **Which population.** The page's technical notes say RESPWatch excludes Long Beach and Pasadena,
  which have their own health departments, so every measure covers LA County DPH's jurisdiction, not
  the whole of county `06037`. Deaths are counted by place of occurrence. The rows are still keyed to
  the county code, as the nearest geography there is.
- **What the hospital figures count.** Per the technical notes, the "total" figures
  (`<p>_hosp_patient_count`, `<p>_icu_patient_count`) are a one-day census taken on the Wednesday of
  the week, from NHSN; the "new" figures (`<p>_hosp_admission_count`) are the week's total admissions.
- **What PIC is.** `pic_death_pct` is the share of death certificates that list pneumonia, influenza
  or COVID-19 as an underlying or contributing cause. Recent weeks are incomplete.
- **Wastewater units are assumed.** The values are around 1e-5 to 1e-4, which fits a concentration
  normalised by PMMoV (a ratio), so the measures are named `_wastewater_ratio`. The model does not
  say. The table's `MMWR Week` labels are a year behind its week-ending dates; the dates are used.
- **Tables published wide by season** (`Covid 2025-2026`, `Flu 2024-25`): the year of a week is the
  season's first year for weeks 40 to 53 and its second otherwise. A new season adds columns, which
  are picked up by name.
- **Percentages are fractions upstream** (positivity, share of ED visits) and are multiplied by 100.
  `pic_death_pct` is already a percentage.
- **Two sets of death counts.** `<p>_death_count` and `pic_<p>_death_count` come from different
  tables and do not always agree; both are loaded under their own names. Recent weeks of both, and
  of `all_cause_death_count`, are incomplete.
- **Laboratory counts come from two tables** (above): this season's and the frozen 2023-24 one.
- **Laboratory positivity is stitched from three tables.** Where they overlap, this season's table
  wins, then `Past seasons`. The other five viruses have no positivity between the end of
  `Past seasons` and the start of this season.
- **Not loaded:** the sentinel-site `ILI` table (the same series as `ili_ed_visits_pct`), ED visits
  by age group (`Agecategories`: four unlabeled proportions), deaths by age and season, the
  Angelenos in Action survey (`AiA-1`), and the "at a glance" report, which repeats the others.
- **The models' table names look hand-made** (`Total Hosp (3)`). If the county renames one, the
  pull fails loudly and names the tables the model has.
- **`report_time` is the time of the pull.**
- The county's page itself runs a bot check on plain HTTP clients. The pipeline never requests it:
  it goes straight to the public Power BI report links, found by opening the page in a browser.
- A week or month still in progress is dropped.
