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

## Decisions and open questions

- **The current season's flu positivity is in two tables** (`hospital1` and `hospital_2`) with
  slightly different values (week 39: 3.44% and 3.40%). `hospital1`, the summary table, is used
  where both have a week.
- **The daily ILI series' newest day is probably incomplete** (it is loaded as published).
- **`Dallas-Fort Worth` is our own label** for the NREVSS region; the county does not define its
  extent.
- **Not loaded yet:** `Expected` and `Detection` of the syndromic table (ESSENCE's model output);
  `hospital2` (flu positivity wide by season, back to 2023-24); `RSV` (regional RSV positives wide by
  season, back to 2023-24, keyed by CDC week only); `school` and `schoo_l` (school absences);
  `flulab` and `Others` (latest week only; `flulab` holds Texas and U.S. figures as text).
- **`report_time` is the time of the pull.**
- A week still in progress is dropped.
