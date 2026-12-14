# ca/san_francisco_respiratory

San Francisco Department of Public Health, weekly respiratory virus datasets on DataSF
(`data.sf.gov`, Socrata). Each has one row per MMWR week and virus (COVID-19, Influenza, RSV;
vaccinations cover COVID-19 and Influenza only). The bulk CSV export of each is archived unmodified.

| Frame | Dataset | Canonical measures (`<p>` is `covid`, `flu` or `rsv`) |
|---|---|---|
| `hosp_admissions` | [ppwr-akuv](https://data.sf.gov/d/ppwr-akuv) | `<p>_hosp_admission_count`, `<p>_hosp_admission_rate` (per 100k), `<p>_hosp_admission_level` |
| `test_results` | [xtu7-vn3r](https://data.sf.gov/d/xtu7-vn3r) | `<p>_test_count`, `<p>_positive_test_count`, `<p>_test_positivity_pct`, `<p>_test_positivity_level` |
| `vaccinations` | [3p28-dfga](https://data.sf.gov/d/3p28-dfga) | `<p>_vaccine_recipient_count`, `<p>_vaccine_recipient_season_count`, `<p>_vaccine_coverage_pct` |
| (not pulled; `nfpa-mg4g.csv` beside the pipeline) | [nfpa-mg4g](https://data.sf.gov/d/nfpa-mg4g), retired | `covid_test_count`, `covid_positive_test_count`, `covid_test_positivity_pct` for weeks before 2025-07-05 |
| (the same file) | [nfpa-mg4g](https://data.sf.gov/d/nfpa-mg4g), retired | `covid_daily_test_count`, `covid_daily_positive_test_count`, `covid_daily_test_positivity_pct`, every day 2020-03-01 to 2026-09-26 |

All rows are `county` `06075`. The weekly measures are `week`, with `reference_time` the Saturday in
`week_end_date`; the three `covid_daily_*` measures are `day`, with `reference_time` the
`specimen_collection_date`.

## COVID-19 test history before July 2025

`test_results` starts with the week ending 2025-07-05. DataSF's earlier dataset,
[nfpa-mg4g](https://data.sf.gov/d/nfpa-mg4g), has daily COVID-19 tests by `specimen_collection_date`
(`tests`, `pos`, `neg`, `indeterminate`, `pct`) from 2020-03-01 to 2026-09-26, with no missing or repeated
days. It was retired on 2026-10-01 and no longer changes (`data_as_of` 2026-10-01 on every row).

- **Weekly, to continue `test_results`.** Days are summed into Sunday-to-Saturday weeks keyed by the
  Saturday, complete weeks only (all of them are: the file starts on a Sunday and ends on a Saturday). Only
  weeks ending before the first week of `test_results` are used, so `test_results` wins from 2025-07-05 on.
  That adds 278 weeks, 2020-03-07 to 2025-06-28, to each of the three COVID-19 test measures.
  `covid_test_positivity_level` is not extended: the archive has no activity level.
- **Positivity is positive tests over all tests**, indeterminate included, because that is how
  `test_results` computes `positivity_rate`. The archive's own daily `pct` is positive over positive plus
  negative (it matches that, rounded to 3 places, on all 2,401 days), so it is not used.
- **Checked against `test_results` where both exist** (pull of 2026-12-13, 65 overlapping weeks,
  2025-07-05 to 2026-09-26). Tests, positives, negatives and indeterminates are equal in the 59 weeks to
  2026-08-15, and positivity computed as positive over all tests equals `positivity_rate` in all 59. Three of
  those weeks have indeterminate results and tell the two definitions apart: week ending 2025-08-23, 215 of
  1,632 tests positive, 2 indeterminate, `positivity_rate` 13.1740% = 215/1632, not 13.1902% = 215/1630;
  likewise 2025-08-30 (12.0399%) and 2025-10-25 (2.1800%). Other spot checks: 2025-07-05 1,278 / 95,
  2025-07-12 1,375 / 133, 2025-12-27 1,825 / 21. In the six weeks from 2026-08-22 `test_results` is a little
  higher (e.g. 849 against 821 tests for the week ending 2026-09-26): results that arrived after the archive
  froze. The backfill ends more than a year before that.
- **The file is kept in the repo, not downloaded.** It is frozen, so `nfpa-mg4g.csv` is the bulk CSV export
  downloaded once on 2026-12-14 (250,134 bytes, sha256 `91b652412a0ca6c87ab1af44902296c5e08d400dbe5c19b7c36d09aea06938bd`), unmodified, and the pipeline
  reads it in `to_canonical`. Scheduled pulls still make 3 requests. It is not in the raw archive of each
  pull, since it was not part of the pull. A `.gitignore` here un-ignores it (the repo ignores `*.csv`). The
  alternative was a fourth download of 0.25 MB on every pull, more than the other three together.
- **Daily, as well, under names of their own.** The whole archive is also published at its daily step, one
  row per `specimen_collection_date`: `covid_daily_test_count` (`tests`), `covid_daily_positive_test_count`
  (`pos`) and `covid_daily_test_positivity_pct` (`pos` / `tests` × 100, all tests in the denominator as
  for the weekly series; no row on a day with no tests, of which the archive has none). 2,401 rows each,
  2020-03-01 to 2026-09-26, including the days the weekly `test_results` also covers. They are separate
  measures, not more rows under the weekly names, because the API does not return `time_type`: daily and
  weekly rows under one name could not be told apart. The word `daily` in the name is what Canary reads
  as the detail "daily" (its tagger gives these the same pathogen, measure and type as the weekly ones,
  and does not treat them as variants).
- **The last six weeks or so of the daily series are slightly low.** The archive froze on 2026-10-01
  before late results for its last days arrived: in the six weeks from 2026-08-16 to 2026-09-26 its
  sums fall a little short of `test_results` (above). These days are kept as published; they will never be
  revised, since the dataset is retired.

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
