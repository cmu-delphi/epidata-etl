# ca/san_francisco_respiratory

San Francisco Department of Public Health, weekly respiratory virus datasets on DataSF
(`data.sf.gov`, Socrata). Each has one row per MMWR week and virus (COVID-19, Influenza, RSV;
vaccinations cover COVID-19 and Influenza only). The bulk CSV export of each is archived unmodified.

| Frame | Dataset | Canonical measures (`<p>` is `covid`, `flu` or `rsv`) |
|---|---|---|
| `hosp_admissions` | [ppwr-akuv](https://data.sf.gov/d/ppwr-akuv) | `<p>_hosp_admission_count`, `<p>_hosp_admission_rate` (per 100k), `<p>_hosp_admission_level` |
| `test_results` | [xtu7-vn3r](https://data.sf.gov/d/xtu7-vn3r) | `<p>_test_count`, `<p>_positive_test_count`, `<p>_test_positivity_pct`, `<p>_test_positivity_level` |
| `vaccinations` | [3p28-dfga](https://data.sf.gov/d/3p28-dfga) | `<p>_vaccine_recipient_count`, `<p>_vaccine_recipient_season_count`, `<p>_vaccine_coverage_pct` |

All rows are `county` `06075`, `week`, with `reference_time` the Saturday in `week_end_date`.

## Decisions and open questions

- **Hospital admissions come from NHSN** (the dataset says so), so this series overlaps a federal
  source at a finer geography; it is not an independent measurement.
- **`positivity_rate` is a fraction upstream**; it is multiplied by 100.
- **`trend`** (Increasing / Decreasing / Stable) is not loaded: the canonical schema has no unit
  suffix for it.
- **`report_time` is the time of the pull.** The datasets do carry `data_loaded_at` (when DataSF
  published the rows), which would be a truer report time, but it differs between the three
  datasets and a canonical file holds one report time. Revisit if lag for this source matters.
- A week still in progress is dropped.
