# ca/orange_county_respiratory

Orange County Health Care Agency, [respiratory virus surveillance dashboard](https://www.ochealthinfo.com/respiratoryvirus)
(Power BI on `app.powerbigov.us`). The pipeline reads whole tables of the report's data model over
plain HTTP (`fiftystate.common.powerbi_http`, no browser) and archives the responses unmodified.

| Frame | Model table | Canonical measures | County's stated source |
|---|---|---|---|
| `lab` | `respiratory_summary` | `covid_`, `flu_`, `rsv_test_positivity_pct` | electronic laboratory reporting via CalREDIE |
| `ed_visits` | `respiratory_summary_sys` | `cli_`, `ili_`, `rsv_ed_visits_pct` | NSSP |
| `hospitalizations` | `respiratory_summary_hosp` | `covid_`, `flu_`, `rsv_hosp_patient_pct` | NHSN |
| `deaths`, `deaths_pct` | `respiratory_summary_mortality` | `covid_death_count`, `covid_death_pct` | Cal-IVRS |

All rows are `county` `06059`, `week`, with `reference_time` the Saturday in the table's week-ending
column. Percentages are published as 0-100 and loaded as they are.

Definitions, from the report's Technical Notes page:

- **Test positivity:** positive PCR tests divided by all PCR tests reported, by specimen collection week.
- **Hospitalizations:** respiratory virus inpatients divided by the census of all inpatient beds,
  among reporting hospitals. So this is a share of occupied beds, not admissions.
- **ED visits:** visits meeting the syndrome definition divided by all ED visits, among reporting
  EDs. Definitions: https://ochealthinfo.com/syndromic
- **Deaths:** deaths with an ICD-10 code for COVID-19.

## Decisions and open questions

- **Only about 41 weeks are published** (a rolling window, at the time of writing from February
  2026). History builds up only from our own pulls.
- **`covid_death_pct`** is the mortality table's `Percent` column. The notes do not define it; it is
  presumably COVID-19 deaths as a share of all deaths. Confirm before using.
- **ED and hospital series overlap federal sources** (NSSP, NHSN) at county level; they are not
  independent measurements.
- **Not loaded:** `cumulative_covid_death_count` (one number) and `last_updated`, which would be a
  truer report time than the pull time used now.
- A week still in progress is dropped.
