# tx/dallas_county_respiratory

Dallas County Health and Human Services, [respiratory virus surveillance dashboard](https://www.dallascounty.org/departments/dchhs/data-reports/influenza-surveillance.php)
(Power BI on `app.powerbigov.us`). The pipeline reads whole tables of the report's data model over
plain HTTP (`fiftystate.common.powerbi_http`, no browser) and archives the responses unmodified.

| Frame | Model table | Geography, period | Canonical measures |
|---|---|---|---|
| `ili_ed_daily` | `Syndromic survillance` | county `48113`, day, since September 2022 | `ili_ed_visit_count` |
| `flu_hospital_labs` | `hospital1` | county, week, current season | `flu_test_count`, `flu_positive_test_count`, `flu_test_positivity_pct`, `flu_a_`/`flu_b_positive_test_count`, `flu_hosp_admission_count`, `flu_icu_admission_count`, `flu_pediatric_death_count` |
| `flu_positivity_history` | `hospital_2` | county, week, seasons since 2024-25 | `flu_test_positivity_pct` |
| `nrevss` | `NREVSS` | `state_region` `Dallas-Fort Worth`, week, current season | `<p>_test_count`, `<p>_positive_test_count`, `<p>_test_positivity_pct` for `flu`, `covid`, `rsv`, `adenovirus`, `hmpv`, `parainfluenza`, `rhino_enterovirus` |
| `rsv_history` | `RSV`, kept copy (below) | `state_region` `Dallas-Fort Worth`, week, seasons 2023-24 to 2025-26 | `rsv_positive_test_count`, `rsv_test_positivity_pct` |
| `flu_positivity_2023_24` | `hospital2`, kept copy (below) | county, week, season 2023-24 | `flu_test_positivity_pct` |

Weekly rows have `reference_time` the Saturday ending the CDC week. Positivity is published as a
fraction and multiplied by 100.

What the county says about each (from the report's text boxes):

- **ILI ED visits:** 18 emergency departments in Dallas County hospitals reporting to ESSENCE, counts
  of persons presenting with self-reported chief complaints of ILI.
- **Flu tests, hospitalizations, ICU, pediatric deaths:** 13 hospitals in Dallas County that
  voluntarily take part in the weekly influenza surveillance report. Positives include rapid
  antigen, PCR, DFA and culture results.
- **NREVSS:** "North Texas hospitals participating in health surveillance programs", from NREVSS and
  hospitals reporting directly to DCHHS (the table's `Number of Labs` is 2). It is regional, not the
  county, so it is loaded at `state_region`. Tarrant County's dashboard shows the same series.
- "Data for most recent 4 weeks are preliminary."

## Past seasons

`NREVSS` and `hospital1` hold only the current season, and `hospital_2` starts in 2024-25. Two more
tables of the same model reach further back, wide by season and keyed by CDC week only (no dates):

- `RSV`: the NREVSS region's RSV positives and % positive, one column pair per season, 2023-24 to
  2026-27. Its 2026-27 columns are the same numbers as `NREVSS`'s RSV columns. It has **no test counts**,
  so the past seasons add `rsv_positive_test_count` and `rsv_test_positivity_pct` but not
  `rsv_test_count`.
- `hospital2`: county flu % positive by season, 2023-24 to 2026-27. Only 2023-24 is loaded from it; the
  later seasons are in `hospital_2`, which has dates.

**These seasons cover September to April only**: CDC weeks 38 to 52 (53 in 2025-26) and 1 to 17, the
Saturdays 2023-09-23 to 2024-04-27, 2024-09-21 to 2025-04-26 and 2025-09-20 to 2026-05-02. Nothing is
published for May to mid-September. Loaded: 97 weeks each of the two RSV measures (from 2023-09-23)
and 32 weeks of flu positivity (2023-09-23 to 2024-04-27).

**Dates are derived from the week numbers** (`season_week_ending`), with the repo's MMWR calendar
(`schema.epiweek_ending`): fall weeks belong to the season's first year, spring weeks to its second.
MMWR 2025 has 52 weeks, but the county labels the week ending 2026-01-03 (MMWR 2026 week 1) as 2025-26
**week 53**, and every later week of that season one less than its MMWR number (week 1 ends 2026-01-10,
week 17 ends 2026-05-02). The county's own dated table `hospital_2` says so for every 2025-26 week, and
its dashboard of 2026-04-06 shows RSV week 12 ending 3/28/2026 with the 106 positives that `RSV` has
for week 12. The conversion follows it: in a season with a week-53 label whose first year has 52 MMWR
weeks, the spring weeks shift by one. The run fails unless each kept season has every one of its weeks
(week 53 only in 2025-26) and they come out as consecutive Saturdays.

Checked on 2026-12-14 before loading: converted the same way, `RSV`'s 2026-27 columns give the same 10
dates (2026-09-26 to 2026-11-28) and the same values as the pipeline's `NREVSS` RSV rows; `hospital2`'s
2024-25 and 2025-26 columns give the same 32 and 33 dates and values as `hospital_2` (2025-26 week 53
-> 2026-01-03, week 1 -> 2026-01-10, no week repeated or skipped), and its 2026-27 column equals the
pipeline's `hospital1` positivity. 2023-24 has no week 53 and no dated copy in the model; its dates
are plain MMWR weeks.

**Kept copies, not queried.** Every canonical file is a full snapshot, so rows missing from a pull are
recorded as deleted, and the county rotates these tables each season (a season column may be gone next
year). The completed seasons are therefore read from copies kept in this folder, byte for byte as the
model's `querydata` response for the whole table (`fetch_tables`), fetched 2026-12-14 from the report
linked above:

| File | Model table | sha256 |
|---|---|---|
| `RSV_2026-12-14.json` | `RSV` | `e2a3dafd1ced5e55169dc6b423f4ecb5f4b5e725b1891f4ccaf036c5d4bdd439` |
| `hospital2_2026-12-14.json` | `hospital2` | `84c4db4df46e3a6494381ce4c450734cd2ea81c08e678624e21061768e220657` |

A pull still makes the same requests as before. The copies also hold the then-current 2026-27 columns,
which are not used (the live tables carry that season). A live row for the same measure, place and week
always wins over a kept one. If the county ever revises a completed season, replace the files by hand.

## Decisions and open questions

- **The current season's flu positivity is in two tables** (`hospital1` and `hospital_2`) with
  slightly different values (week 39: 3.44% and 3.40%). `hospital1`, the summary table, is used
  where both have a week.
- **The daily ILI series' newest day is probably incomplete** (it is loaded as published).
- **`Dallas-Fort Worth` is our own label** for the NREVSS region; the county does not define its
  extent.
- **Not loaded yet:** `Expected` and `Detection` of the syndromic table (ESSENCE's model output);
  `hospital2`'s and `RSV`'s current-season columns (the same series as `hospital1` and `NREVSS`);
  `school` and `schoo_l` (school absences);
  `flulab` and `Others` (latest week only; `flulab` holds Texas and U.S. figures as text).
- **`report_time` is the time of the pull.**
- A week still in progress is dropped.
