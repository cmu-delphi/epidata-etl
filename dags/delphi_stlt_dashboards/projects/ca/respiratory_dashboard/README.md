# ca/respiratory_dashboard

## Review notes

- One CDPH file behind the CA Respiratory Virus Dashboard: weekly COVID, flu
  and RSV data for statewide + 6 RPHO regions, by age group. Weeks end
  Saturday. The live file starts with the week ending 2024-07-06; the
  2023/24 season before it (2023-07-08 to 2024-06-29) comes from an older,
  unsuppressed copy of the file that is not revised any more (see "The
  2023/24 season" below).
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
  (seasons run MMWR week 27 to week 26, roughly July to June). The 2023/24
  season comes from an older copy of the file (below). Older data is in
  archived CDPH datasets (not scraped; see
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

## The 2023/24 season

**The weeks 2023-07-08 to 2024-06-29 come from an older version of the
file, published 2025-10-31, without small-count suppression. CDPH no longer
revises them, and they will not change.** Everything from 2024-07-06 on
comes from the live file only.

- **Where it is from.** The same CKAN package has a zip resource,
  `afdfc110-d9a7-4a33-8c2d-1501f0b6e89a`
  (`HISTORY_URL` in `pipeline.py`; the link redirects to a signed S3 URL, and
  GET works where HEAD gets a 403). CKAN last modified it on 2025-10-31. The
  zip (242,922 bytes, sha256
  `710ef54c21a2ed350b17d173f8fbc4b669fb8789667231e49b5caec1c94c7968`) holds
  `respiratory-virus-dashboard.csv` and a `datapackage.json`. The CSV has
  the live file's columns without the six vaccine columns, and covers
  2023-07-08 to 2025-10-25 (seasons 2023/24, 2024/25 and part of 2025/26),
  statewide plus the 6 regions, age groups `All Ages`, `0-17 yrs`,
  `18-64 yrs`, `>64 yrs`.
- **How it is kept.** `respiratory-virus-dashboard-2025-10-31.csv` in this
  folder is that CSV, extracted from a copy of the zip downloaded on
  2026-12-14 and kept byte for byte, uncut (837,091 bytes, sha256
  `3d454a43bff6166d51e09f2037a6aa4f93962368a0253c58223f60b0823e7ca9`).
  It is small enough to keep whole. `parse` reads it from disk on every run
  and appends its rows for weeks before 2024-07-06 (`HISTORY_BEFORE`) to the
  live file's rows. Every canonical file is a full snapshot, and rows missing
  from a snapshot are recorded as deleted, so the history has to be in every
  pull. A scheduled pull still makes one request. The file is not in the raw
  archive of each pull, because it is not part of the pull. A `.gitignore`
  here un-ignores it (the repo ignores `*.csv`).
- **The live file wins** from its first week on, even where it is blank:
  for example it blanks flu A/B counts for 2025-07 to 2025-10 and suppresses
  small counts, and the older copy is not used to fill either.
- **The run fails** if the live file ever starts before 2024-07-06, or if
  the older copy's columns stop matching the live file's, vaccine columns
  aside. If the live file starts after 2024-07-06, the run logs a warning:
  those weeks are then in neither file.
- **Names.** Geo, measure and stratum names come out exactly as the live
  file's do. There are two exceptions:
  - The weekly `0-17 yrs` group has no live equivalent, because the live file
    splits it into `0-4 yrs` and `5-17 yrs`. It is loaded as `age=0-17 yrs`,
    the stratum our 2026-08-04 pull also produced, for 2023/24 only. It
    cannot be split.
  - The season pediatric death totals are on `0-17 yrs` in the older copy
    and on `<18 yrs` in the live file. Both files give the same 2024/25
    totals (COVID 9, flu 44; RSV 8 against 9). The 2023/24 totals (COVID 11,
    flu 19, RSV 7) are therefore loaded as `age=<18 yrs`.
- **What it carries for 2023/24:** test counts, positivity and levels for
  all three viruses (every region and age group); COVID admissions, rates
  and levels only from 2024-01-13 (no flu or RSV admissions); deaths and
  death shares. It has no flu A/B counts. Weeks: 52. Canonical rows from
  the offline parse of 2026-12-14: 28,917. Per measure: 4,368 for each test
  count, positivity and level measure and each `*_death_pct`; 4,974 for the
  four death counts together; 700 for each COVID admission measure; 3
  season totals.
- **Not loaded: statewide ED %** (`{covid,flu,rsv}_ed_visits_pct`, 156
  rows). The older copy has them, but on a higher basis than the live series
  they would join: over the 2024/25 weeks both files hold, live is 0.78 of
  the older copy for COVID, 0.77 for flu and 0.69 for RSV (flu peak
  2025-02-01: 9.6 in the older copy, 6.5 live). They also duplicate CDC's
  NSSP data. The series therefore starts 2024-07-06.
- **Not loaded: Greater Sierra-Sacramento death counts**
  (`all_cause_death_count` and `{covid,flu,rsv}_death_count`, all age
  groups). In the older copy they are about a ninth of the live file's for
  the same weeks. All ages, week ending 2024-07-06: 58 all-cause deaths in
  the older copy, 501 in the live file, for about 3 million people. The older
  copy's six regions also add up to about 450 deaths a week less than its
  own statewide total all through 2023/24 (2023-07-08: 5,129 statewide
  against 4,685 for the regions). In the live file they add up exactly. Its
  Greater Sierra-Sacramento `*_death_pct` agree with the live file and are
  loaded.
- **Small counts are not suppressed** in 2023/24 (counts of 1–10 and their %
  and rates are present). From 2024-07-06 on the live file blanks them.

### Continuity across the join (older copy 2024-06-29, then live 2024-07-06)

Statewide, all ages: COVID positivity 8.14% → 9.94% (7.07% the week
before; the summer 2024 wave); flu positivity 2.66% → 2.52%; flu tests
48,253 → 47,116; COVID admissions 1,488 → 1,750 (rate 3.80 → 4.47);
all-cause deaths 5,420 → 5,411; COVID ED % 2.2 → 2.2. Los Angeles, all ages:
COVID positivity 5.76% → 7.15%; flu tests 11,003 → 9,965; all-cause deaths
1,251 → 1,254; COVID admission rate 3.23 → 3.52. These look like
epidemiology.

Two series break at the join for reasons other than epidemiology:

- **Bay Area flu and RSV test counts (and so their positivity).** Flu
  tests 15,968 → 8,179 and flu positivity 2.76% → 4.55%; RSV tests
  13,484 → 5,739 and RSV positivity 0.23% → 0.47%. The drop is mostly in
  `18-64 yrs` and `>64 yrs`. The older copy has the same drop, but later: its
  Bay Area flu tests go from 14,852 to 9,413 in the week ending 2024-08-10.
  The live file has the lower level from 2024-07-06. So the 2023/24 Bay Area
  flu and RSV test counts are on the older, higher basis. Statewide counts
  show no such step. Loaded as published; the cause is unknown.
- **Statewide ED % (NSSP), likely.** The two files agree on 2024-07-06
  (COVID 2.2), but over the rest of 2024/25 the live file is lower than the
  older copy for the same weeks. Summed over the season, live is 0.78 of the
  older copy for COVID, 0.77 for flu and 0.69 for RSV. At the flu peak,
  2025-02-01, the older copy has 9.6 and the live file 6.5. So the 2023/24
  ED % are probably on an older, higher basis than the live series they
  would join, and they are not loaded (above).

Other revisions between the two files over 2024/25 are small: tests,
positives and admissions agree within about 10% per region and age group.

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

- **Expected about July 2027:** the live file drops its oldest season,
  2024/25, and will start 2025-07-05. The run will then warn, and the
  snapshots will record 2024/25 as deleted, unless that season is kept from
  somewhere too. That needs a decision before then. The older copy here
  has 2024/25, but unsuppressed and differing as described above.

- **Seen 2026-10-23 (live file; next pull):** age stratum `age=0-17 yrs`
  ended; `age=0-4 yrs` and `age=5-17 yrs` started, back-filled over all
  history. `age=<18 yrs` started too, carrying only vaccine coverage and
  pediatric deaths. Relation: counts should sum exactly (0-4 + 5-17 =
  0-17), but counts of 1–10 are now suppressed, so sums of the new groups
  can fall short. Rates and % are not comparable.
