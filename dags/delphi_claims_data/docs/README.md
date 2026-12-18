# Claims data (hospital admissions and doctor visits)

Daily vendor claims counts, delivered as gzipped CSVs over SFTP, turned into
percentage signals at county, hrr, msa, hhs, state, `state_region`,
census region/division and nation level. The ingest and dedupe rules are in
[ingest_dedupe.md](ingest_dedupe.md). This page covers what the data is and how
it is transformed.

## Sources and signals

Two sources, each with its own asset DAG and its own versioned table:

| Source | Versioned table | Signals |
| --- | --- | --- |
| `inpatient_adm` | `claims_data_versioned.inpatient_adm` | `claims_inpatient_adm_pct_claims_covid`, `_pct_claims_flu`, `_pct_ari_other` |
| `outpatient_ov` | `claims_data_versioned.outpatient_ov` | `claims_outpatient_ov_pct_claims_covid`, `_pct_claims_flu`, `_pct_ari_other` |

Each raw row is one (service date, county, hrr, age group) cell with five counts:
`denominator`, `flu1`, `covid_like`, `flu_like`, `mixed`. The `mixed` and
`flu_like` columns are the unknown-code columns: during the pandemic they stood
in for covid, so the covid signal includes them until
`COVID_INCLUDES_UNKNOWN_END_DATE`.

## DAGs

- `claims_data_<source>_asset` (`claims_asset.py`): scans the SFTP for new
  deliveries and emits one asset event per file. Daily at 22:00 UTC, outpatient
  30 minutes later.
- `claims_data_backfill_asset` (`claims_backfill_asset.py`): the manual version
  of the above, over a date range.
- `claims_data` (`claims_pipeline.py`): consumes the asset events and processes
  one delivery. `source` in the event picks the versioned table.
- `claims_data_{inpatient,outpatient}_nowcast`: nowcast DAGs that read the
  versioned tables (`state` and `nation` only). Config is in `utils/constants.py`.

## Transformations (`claims_data`)

All of this runs in Postgres. Per-run tables are named `<step>_<source_timestamp_key>`
and dropped at the end.

1. **Load** the raw file(s) into `raw_*`. A delivery can be chunked into several
   files that share a key.
2. **Normalize** (`include/sql/claims/normalize_claims.sql`): sum out age group
   and hrr name, drop null dates and geos, drop service dates after the report
   date or before `DATA_START_DATE`, and drop the first of each month (the vendor
   data there is garbage). One grouped pass per native geo, `county` and `hrr`,
   then melt to long form (one row per measure).
3. **Shrink** to the versioning window plus a 6-day smoothing warmup, so windowed
   runs match full-history runs.
4. **Geomap** (`geomap_other_geos`): sum the county counts into `msa`, `hhs`,
   `state`, `state_region`, `census_region`, `census_division` and `nation`
   through the crosswalk, pinned to version `20200101` (the newer GeoCorr
   versions lack a FIPS code this data uses). It runs on counts, before
   smoothing and before any ratio, so every geo gets exact numerators and
   denominators. `hrr` is native and is not mapped. See the geomap docs
   ([dags/delphi_geomap/docs/README.md](../../delphi_geomap/docs/README.md)).
5. **Smooth**: 7-day trailing sum of all five counts (`include/sql/common/smooth_long_table.sql`,
   `docs/SMOOTHING.md`). A window needs at least 5 reported days. Geomap has to run
   first because smoothing censors on that minimum and the two don't commute.
6. **Censor, ratio, insert** (`include/sql/claims/censor_ratio_insert.sql`):
   - Drop rows with a null denominator or one under `CENSOR_THRESHOLD` (100).
     This applies to every geo, `state_region` included.
   - `pct_covid = (covid_like + flu_like) / denominator * 100` before
     `COVID_INCLUDES_UNKNOWN_END_DATE`, `covid_like / denominator * 100` after.
   - `pct_ari_other = (mixed + flu_like) / denominator * 100` from
     `UNKNOWN_SIGNAL_START_DATE`.
   - `pct_flu = flu1 / denominator * 100`.
   - Insert one long row per signal. `fill_method` is `source` for `county` and
     `hrr`, and `zero` for every geomapped geo.
7. **Version** the long table into `claims_data_versioned.<source>`
   (`make_versioning_tasks`).

## Row counts

A raw file has far more rows than the pipeline writes to the versioned table.
Most of the drop is the normalize sum, not the melt or the shrink. Each step logs
its count through `log_rows` (steps `raw_loaded`, `normalized`, `melted`,
`melted_shrunk`, `summed`, `censored`).

| Step | Effect on row count |
| --- | --- |
| Raw load | One row per service date x county x hrr x age group. |
| Normalize | The big drop: summing out age group and hrr name collapses each (geo, date) to one row. The date and null filters remove little. |
| Melt | Multiplies by 5, one row per measure. NULLs are kept. |
| Shrink | Deletes rows older than `time_window_days` plus warmup. Skipped when `time_window_days` is negative. Backfill defaults to 60, and the first file of each month scans full history. |
| Geomap | Adds seven derived geos. |
| Smooth and censor | The 7-day sum trims leading partial windows. Censoring deletes rows with denominator under 100. |
| Insert | Up to 3 long rows (one per signal) per surviving (geo, date) row. |

So the count reaching versioning mixes shrinking steps (normalize, shrink,
censor) with growing ones (melt x5, derived geos, 3 signals) and cannot be
compared directly to the raw count.

Worked example, one full-history outpatient file (delivered 2026-10-15),
measured in DuckDB with the normalize filters. Figures are rounded, and a typical
early-2020 delivery is far smaller.

| Stage | Rows |
| --- | --- |
| Raw | ~100M |
| After date filters | ~96.5M |
| Normalized (county ~6.8M + hrr ~0.76M) | ~7.6M, about 13x smaller than raw |
| Melted (x5) | ~38M |

The file has 19 distinct age-group values. Summing them out, plus the county-hrr
cell split, accounts for nearly all of the reduction, and the date filters remove
about 4%. Not yet verified: that a ~2M-row early-2020 file lands near 200k rows
per file. Check against the `log_rows` output of a real run.

## Geo levels

| `geo_type` | Origin | Censored below 100 denominator |
| --- | --- | --- |
| `county`, `hrr` | native columns in the file | yes |
| `msa`, `hhs`, `state`, `census_region`, `census_division`, `nation` | county sum via crosswalk | yes |
| `state_region` | county sum via crosswalk, California RPHO regions only | no (still needs denominator > 0) |

## Where to change things

- Constants (thresholds, dates, crosswalk pin, nowcast configs): `utils/constants.py`.
- Task code: `utils/claims_tasks.py`. SQL: `include/sql/claims/`.
- Tests: `tests/delphi_claims/`.
