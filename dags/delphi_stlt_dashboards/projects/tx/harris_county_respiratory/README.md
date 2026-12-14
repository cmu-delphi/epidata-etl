# tx/harris_county_respiratory

Harris County Public Health, [respiratory viruses dashboard](https://publichealth.harriscountytx.gov/About/Offices/Office-of-Epidemiology-Surveillance-Emerging-Diseases/Communicable-Emerging-Disease-Program/respiratory-Viruses)
(Power BI on `app.powerbigov.us`). The pipeline asks for whole tables of the report's data model over
plain HTTP (`fiftystate.common.powerbi_http`, no browser) and archives the responses unmodified.

Everything is weekly, with `reference_time` the Saturday ending the week, and loaded as published
(percentages are already on a 0–100 scale).

| Frame | Model table | Geography, period | Canonical measures |
|---|---|---|---|
| `ili_visits` | `flu_essence_week_ending_counts (2)` | county `48201`, since January 2018 | `ili_visit_count` |
| `rsv_visits` | `rsv_essence_week_ending_counts` | county, since January 2018 | `rsv_visit_count` |
| `covid_visits` | `covid_essence_week_ending_counts` | county, 2020-03-21 to 2024-05-11 only | `covid_visit_count` |
| `visit_shares` | `Flu_RSV_Percent_Levels` | county, since January 2018 | `ili_visits_pct`, `rsv_visits_pct` |
| `flu_positive_tests` | `flu_nedss_week_ending_counts (2)` | county (see below), since September 2018 | `flu_positive_test_count` |
| `summary` | `flu_executive_summary` | county, since September 2024 | `flu_pediatric_death_count` |
| `flu_positivity` | `flu_nrevss_week_ending_counts (2)` | `state_region` `Houston area`, September 2020 to February 2026 | `flu_test_positivity_pct` |
| `rsv_positivity` | `rsv_nrevss_week_ending_counts` | `Houston area`, July 2018 to February 2026 | `rsv_test_positivity_pct` |
| `flu_subtypes_2024`, `_2025` | `flu_nrevss_week_ending_counts_24`, `_25` | `Houston area`, January 2024 to February 2026 | `flu_test_count`; `flu_a_h1n1_`, `flu_a_h3n2_`, `flu_a_unsubtyped_`, `flu_b_test_positivity_pct` |
| `rsv_tests_2024`, `_2025` | `rsv_nrevss_week_ending_24`, `_25` | `Houston area`, January 2024 to February 2026 | `rsv_test_count` |

What the county says (the report's "Data Details" page and chart notes):

- **Visits (ESSENCE):** "facility visits of patients with a Harris County address". Facilities are
  emergency departments but also inpatient, urgent care, primary care and specialty clinics, so the
  measures are `_visit_`, not `_ed_visit_`. The percentages are ILI and RSV visits "among all
  facility visits by Harris County residents". The RSV chart is titled "Positive RSV facility
  visits". ILI "can capture other respiratory conditions such as RSV and COVID".
- **COVID-19 visits** are encounters with a COVID-19 discharge diagnosis. The series is static:
  "Covid-19 is no longer reportable throughout Essence".
- **Positive flu tests (NEDSS)** are "reported by participating facilities" for the *HCPH
  jurisdiction*. A change in how electronic laboratory reports were recorded around the week ending
  2023-12-30 "may have contributed to the significant decrease".
- **NREVSS** tests are "submitted by participating NREVSS laboratories in the Houston Area".
- The whole dashboard "does not represent a comprehensive dataset for the entire county", only what
  partners report voluntarily. It is updated weekly.

## Decisions and open questions

- **`flu_positive_test_count` is loaded at county level but covers the HCPH jurisdiction**, which
  we take to be Harris County outside the City of Houston (Houston has its own health department).
  Open question: confirm, and decide whether it needs a different geography.
- **`Houston area` is our own label** for the NREVSS laboratories' region. The charts are titled
  "Harris County: NREVSS Data", the notes say Houston area laboratories; we follow the notes.
- **NREVSS stops at the week ending 2026-02-14.** Nothing newer is published. Checked on the pull of
  2026-12-13, when the ESSENCE, NEDSS and summary tables ran to 2026-12-05: every NREVSS table in the
  model (`flu_nrevss_week_ending_counts (2)`, `rsv_nrevss_week_ending_counts`, the `_24`/`_25` season
  tables) ends at 2026-02-14, and the model has no 2026–27 table (no `_26`). The county stopped
  filling them; no other table in the model holds test positivity, tests or subtypes. If a `_26`
  table appears, it must be added to `_NREVSS_TABLES` by hand, since tables are asked for by name.
  So the run **fails** when the model's schema (already fetched with every pull) lists a table with
  "nrevss" in its name that the pipeline does not read, naming it (`check_model_tables`). Any other
  table we neither read nor list as left out only logs a warning. (`rsv_test_positivity_pct` ends a week earlier, 2026-02-07, because
  the 0 for 2026-02-14 is not loaded; see below.)
- **COVID-19 visits stop at 2024-05-11**: the county retired the measure (see above), and the model
  has no other COVID-19 table.
- **`flu_test_positivity_pct` is not consistently defined upstream.** Compared with the subtype
  table, through early 2025 it equals influenza A plus B; in the 2025–26 season it equals influenza
  A only (week ending 2026-02-14: 7.2 published, with B a further 7.0). It is loaded as published;
  the subtype measures are the safer ones for recent weeks.
- **The newest RSV positivity (0 beside 1,142 tests, 9.1 the week before) is not loaded**: it looks
  unfilled, not zero.
- `flu_test_count` and `rsv_test_count` are identical every week (one multiplex panel, presumably).
- The 2025 subtype table has one empty row, which is dropped. The 2025 charts count rows instead of
  summing them, so they are wrong on the dashboard; the table underneath is fine.
- **Not loaded yet:**
  - `Category_ILI`, `Category_RSV` and the trend arrows in `Flu_RSV_Percent_Levels` (activity levels
    Minimal to Very High from fixed thresholds on the visit percentages; categorical);
  - `flu_student_absent_week_ending_counts (2)` (school absences due to ILI from the schools that
    report; all zero in recent weeks);
  - `# Respiratory Outbreaks Monitoring` in `flu_executive_summary` ("current outbreaks only");
  - `flu_map` (cumulative ImmTrac2 flu vaccination percentage by ZIP code and month, which the
    county says should not be read as actual vaccination rates).
- **`report_time` is the time of the pull.** The model's `report refresh date time` table holds the
  county's own refresh time.
- A week still in progress is dropped.
