# ca/los_angeles_respwatch

Los Angeles County Department of Public Health, [RESPWatch](http://publichealth.lacounty.gov/acd/respwatch/).
The page embeds seven Power BI reports (`app.powerbigov.us`). This pipeline reads the data model of
the Hospitalizations report over plain HTTP (`fiftystate.common.powerbi_http`, no browser): it asks
for whole tables rather than replaying each chart, and archives the responses unmodified.

| Frame | Model table | Canonical measures (`<p>` is `covid`, `flu` or `rsv`) |
|---|---|---|
| `hosp_census` | `Total Hosp (3)` | `<p>_hosp_patient_count`, `<p>_icu_patient_count` |
| `hosp_admissions` | `New Hosp (3)` | `<p>_hosp_admission_count` |
| `deaths` | `Death Counts` | `<p>_death_count` (current season only) |
| `pic_mortality` | `PIC Thresholds` | `pic_death_pct` (pneumonia, influenza and COVID-19 deaths as a percentage of all deaths, since 2020) |

All rows are `county` `06037`, `week`, with `reference_time` the Saturday ending the MMWR week.

## Decisions and open questions

- **What the census counts.** `Total … Hospitalizations` and the ICU columns look like patients in
  hospital (a census), not admissions; whether the weekly figure is a day's count or a weekly
  average is not stated in the model. Check the page's technical notes before using the level.
- **Which population.** Long Beach and Pasadena have their own health departments. Whether these
  tables cover the whole county or only LA County DPH's jurisdiction is not checked yet.
- **Admissions are published wide**, one column per virus and season (`Covid 2025-2026`). The year
  of a week is the season's first year for weeks 40 to 53 and its second otherwise. A new season
  adds columns, which are picked up by name.
- **Not loaded yet** from this model: `Summary` (weekly laboratory tests and positivity for flu,
  RSV, SARS-CoV-2 and five other viruses, but the rows stop in December 2023), `Table 1 (Master)`
  (wastewater concentrations, units unclear), `COVID Age`, `AiA-1` (Angelenos in Action survey).
  The other six reports (at a glance, viruses, wastewater, emergency department, mortality, MIS-C)
  have their own models and probably fresher versions of some of these.
- **The model's table names look hand-made** (`Total Hosp (3)`). If the county renames one, the
  pull fails loudly and names the tables the model has.
- **`report_time` is the time of the pull.**
- The county's page itself runs a bot check on plain HTTP clients. The pipeline never requests it:
  it goes straight to the public Power BI report link, found by opening the page in a browser.
- A week still in progress is dropped.
