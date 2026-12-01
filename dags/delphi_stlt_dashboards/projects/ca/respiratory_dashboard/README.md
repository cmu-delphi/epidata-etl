# ca/respiratory_dashboard

## Review notes

- One CDPH file behind the CA Respiratory Virus Dashboard: weekly COVID, flu
  and RSV data for statewide + 6 RPHO regions, by age group. Weeks end
  Saturday. History starts with the week ending 2024-07-06.
- Each measure family comes from a different system: **test counts and
  positivity** from CalREDIE electronic lab reports (NAAT tests, by specimen
  collection week); **ED visit %** from CDC NSSP (statewide, all ages only,
  rounded to 0.1); **admissions** from NHSN; **deaths** from death
  certificates that mention the virus anywhere (not lab-confirmed).
- `*_death_pct` is the **% of all-cause deaths** that mention the virus, so
  small age/region cells hit 100%. `*_hosp_admission_rate` is per 100k. Statewide peaks in 2024/25: flu 11.6 (2025-02-01), COVID 8.0
  (2024-08-24), RSV 2.5 (2025-01-04).
- Flu/RSV admissions start 2024-11-02, when NHSN reporting became mandatory.
  COVID admissions go back to 2024-07-06, but CDPH says the May–Oct 2024
  values are **modeled (imputed)**, not reported.
- **Week ending 2024-12-28 is broken upstream.** CDPH ships duplicate rows
  for it (labelled MMWR week 52 and a nonexistent week 53), and the
  population that week is doubled (statewide 79.0M), which halves that
  week's admission rates. The pipeline drops the week-53 rows and nulls the
  admission rates on rows with the doubled population, so rates have a
  one-week gap there. In our 2026-08-04 snapshot the test counts are
  doubled too (flu positives 71,884 vs ~30k around it); the live file has
  fixed them. The ED % for that week is dropped because the duplicate rows
  disagree.
- **Recent deaths fill in late.** All-cause deaths for the week ending
  2026-07-25 were 800 in the 2026-08-04 file and 5,096 by 2026-10-23. The
  last ~3 weeks are incomplete. Lab and admission counts revise only slightly.
- **Upstream changed after our last pull (2026-08-04).** The `0-17 yrs` age
  group is replaced by `0-4 yrs` and `5-17 yrs` for all history, and counts
  of 1–10 (plus their % and rate) are now blank. The next run will drop the
  `age=0-17 yrs` series, add the two new ones, and leave many small-cell
  values missing where they used to be small numbers.
- Usefulness: statewide admissions duplicate CDC's NHSN state data and
  statewide ED % duplicates NSSP. What only CDPH has: the RPHO-region and age
  breakdowns, statewide lab positivity from all electronic lab reports, and
  death-certificate shares.

## Upstream

- CHHS Open Data (CKAN) package `respiratory-virus-dashboard`, resource
  `rv-dashboard.csv` (`_URL` in `pipeline.py`). One wide CSV: one row per
  season × age group × region × week. The human-facing dashboard (Power BI)
  is drawn from the same data.
- The package has a data dictionary CSV and a long description (CKAN
  `notes`) with the definitions summarized here. Neither is archived by the
  pipeline.
- Updated most Fridays (the 2026-10-23 update landed around 15:00 by the CKAN timestamp); admissions are pulled from NHSN the
  Thursday before. The CSV is overwritten in place, so our raw archive is
  the only record of past versions. Our archive currently holds one pull,
  2026-08-04 (data through 2026-07-25).
- Coverage: the file always holds the current and two previous seasons
  (seasons run MMWR week 27 to week 26, roughly July to June). Older data is
  in archived CDPH datasets (not scraped; see
  `notes/scraping-investigations/california.md`).
- Suppression (live file, 2026-10-23): counts from 1 to 10 are blank, and
  so are the % and rates computed from them; zeros are shown. Statewide flu
  deaths are blank for 72 of 124 weeks, and Rural North COVID admissions
  for 75 of 121 weeks. The 2026-08-04 file had no suppression.
- Vaccine columns were added upstream after 2026-08-04, so vaccine measures
  exist only from the next pull on (with history back to 2024-07-06).
- Age groups in the live file: `All Ages`, `0-4 yrs`, `5-17 yrs`,
  `18-64 yrs`, `>64 yrs`, plus `<18 yrs`, which carries only vaccine
  coverage and pediatric deaths. In the 2026-08-04 file: `All Ages`,
  `0-17 yrs`, `18-64 yrs`, `>64 yrs`.

## Measures

Weekly (`time_type="week"`), stratum `age=<AGE_GRP>` (null for All Ages):

| Upstream | Canonical measure | Notes |
|---|---|---|
| `{COV,FLU,RSV}_POSITIVES` | `{covid,flu,rsv}_positive_test_count` | positive NAAT results |
| `{COV,FLU,RSV}_TOTAL_TESTS` | `{covid,flu,rsv}_test_count` | all NAAT results |
| `{COV,FLU,RSV}_TP` | `{covid,flu,rsv}_test_positivity_pct` | positives ÷ tests |
| `{COV,FLU,RSV}_TP_LEVEL` | `{covid,flu,rsv}_test_positivity_level` | categorical |
| `FLU_A_TESTS`, `FLU_B_TESTS` | `flu_a_positive_test_count`, `flu_b_positive_test_count` | **positive** flu A / flu B results despite the upstream names; from 2026-07-11 only |
| `{COV,FLU,RSV}_ED_VISITS` | `{covid,flu,rsv}_ed_visits_pct` | NSSP % of ED visits; statewide All Ages only |
| `{COV,FLU,RSV}_ADM` | `{covid,flu,rsv}_hosp_admission_count` | NHSN new admissions |
| `{COV,FLU,RSV}_ADM_RATE` | `{covid,flu,rsv}_hosp_admission_rate` | per 100k (DOF population) |
| `{COV,FLU,RSV}_ADM_LEVEL` | `{covid,flu,rsv}_hosp_admission_level` | categorical |
| `TOTAL_DEATHS` | `all_cause_death_count` | |
| `{COV,FLU,RSV}_DEATHS` | `{covid,flu,rsv}_death_count` | virus mentioned on certificate |
| `{COV,FLU,RSV}_DEATHS_PER` | `{covid,flu,rsv}_death_pct` | % of all-cause deaths |
| `{COV,FLU}_DOSE_COUNT` | `{covid,flu}_vaccine_dose_count` | doses given that week |
| `{COV,FLU}_CUMULATIVE_DOSE_COUNT` | `{covid,flu}_vaccine_dose_season_count` | running total; resets each season (COVID: when a new vaccine product comes out) |
| `{COV,FLU}_VAX_COVERAGE` (statewide) | `{covid,flu}_vaccine_coverage_pct` | modeled coverage, a single % |
| `{COV,FLU}_VAX_COVERAGE` (regions) | `{covid,flu}_vaccine_coverage_level` | categorical: a range such as `5-15%` |

Vaccine coverage exists only for `All Ages`, `<18 yrs` and `>64 yrs`; dose
counts for every age group except `<18 yrs`.

Season totals (`time_type="season"`), statewide, pediatric age group only:

| Upstream | Canonical measure |
|---|---|
| `SEASON_COV_PED_DEATHS` | `covid_pediatric_season_death_count` |
| `SEASON_FLU_PED_DEATHS` | `flu_pediatric_season_death_count` |
| `SEASON_RSV_PED_DEATHS` | `rsv_pediatric_season_death_count` |

Every weekly row of a season carries the same, latest season total (for
example 2024/25: COVID 9, flu 44, RSV 8). It is not a running total.
Pediatric deaths count lab-confirmed cases reported by providers (flu under
18, RSV under 5); COVID pediatric deaths are death-file matches to a
positive PCR within 30 days (CSTE clinical criteria from 2026/27 on).

Not published: `SEASON`, `MMWR_WEEK`/`MMWR_YEAR` (derivable from
`WEEKENDING`), `POP` (doubled on 2024-12-28, and it varies week to week
within a season, although CDPH says it uses one population per season).

Level columns (`Very Low` … `Very High`) are CDPH activity tiers with
thresholds based on 5 prior seasons (all-ages COVID positivity, for example:
<2, 2–7, 7–11, 11–16, >16%). The data dictionary labels the top tier
"Very Low" by mistake; the data says `Very High`.

### Pipeline handling

- Rows whose `MMWR_WEEK`/`MMWR_YEAR` disagree with `WEEKENDING` are dropped
  (the 2024 "week 53" rows: 28 in the 2026-08-04 file, 36 in the live file).
- Admission rates are nulled where `POP` is over 1.5× its median for that
  region, age group and season (the doubled 2024-12-28 population).
- Exact duplicate rows are deduplicated. Keys whose duplicates disagree are
  dropped (the three ED % values for 2024-12-28).

Geography and region populations: `projects/ca/README.md`.

## Drift

- **Seen 2026-10-23 (live file; next pull):** age stratum `age=0-17 yrs`
  ended; `age=0-4 yrs` and `age=5-17 yrs` started, back-filled over all
  history. `age=<18 yrs` started too, carrying only vaccine coverage and
  pediatric deaths. Relation: counts should sum exactly (0-4 + 5-17 =
  0-17), but counts of 1–10 are now suppressed, so sums of the new groups
  can fall short. Rates and % are not comparable.
