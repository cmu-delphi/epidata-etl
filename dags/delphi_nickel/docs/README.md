# Nickel raw parquet schema

The Nickel pipeline ingests a single large Parquet file per pull, landed in
S3 at `nickel/{YYYYMMDD}/pull_data_{YYYYMMDDTHHMMSS}.parquet`. The file is the
raw, un-normalized extract: one row per `(state, zip, age_group, encountertype,
reference_date)` cell, with per-pathogen positive-lab counts alongside a total
encounter count. Downstream tasks geomap, normalize to long format, and compute
percent-positivity signals from these columns.

A recent pull held ~203M rows in a ~1 GB file.

## Columns

| Column | Type | Description |
| --- | --- | --- |
| `state` | String | US state / territory two-letter code (also military `AA`/`AE`/`AP`). ~59 distinct; occasionally null. |
| `zip` | String | 5-digit ZIP code (kept as text to preserve leading zeros). ~17k distinct; occasionally null. |
| `age_group` | String | One of `<1`, `1-4`, `5-17`, `18-49`, `50-64`, `65+`. Null when age is unknown. |
| `encountertype` | String | Encounter setting. Raw two-letter codes (`AV`, `ED`, `IP`, `TH`, `OA`, `IS`, `OS`, `IC`, `OT`) plus the grouped `delphi_ED`, `delphi_IP`, `delphi_OP` buckets. Null for un-grouped rows. See note below. |
| `reference_date` | Date | The date the encounters/labs are attributed to — the pipeline's time column (mapped to `time_value` downstream). |
| `total_encounters` | Int64 | Count of encounters in the cell — the denominator for percent-positivity. Range observed 0–~52k. |
| `flu1` | Int64 | Positive influenza labs in the cell. |
| `resp_synd` | Int64 | Positive respiratory-syndrome labs in the cell. |
| `rsv` | Int64 | Positive RSV labs in the cell. |
| `covid` | Int64 | Positive COVID-19 labs in the cell. |
| `diarrhea` | Int64 | Positive diarrhea/GI labs in the cell. |

The pathogen columns (`flu1`, `resp_synd`, `rsv`, `covid`, `diarrhea`) are
numerators; `total_encounters` is the shared denominator. Percent positivity is
`numerator / total_encounters` per signal.

## Notes on `encountertype`

The raw two-letter codes are retained for archival only. What the pipeline
reports on is the grouped encounter type the source query builds:

- `delphi_IP` ← `TH`, `AV`, `OA`
- `delphi_OP` ← (outpatient codes)
- `delphi_ED` ← `ED`, `OS`

`IS` (Non-Acute Institutional Stay), `IC` (Institutional Professional Consult),
and `OT` (Other) are never grouped into a `delphi_*` bucket and are dropped at
normalization. See `dags/delphi_nickel/utils/constants.py`
(`ENCOUNTERTYPES_MAP`) and the `encountertype` CASE in
`dags/delphi_nickel/queries/encounters_pos_lab_in_numer_age_groups_*.sql`.

## Data quality

- `reference_date` can contain junk sentinel values far outside the real range
  (e.g. `1840-12-31` and `2027-07-15` (date a year ahead in the future filled
  with NULL)); the realistic max is recent. Filter on `reference_date` when
  subsetting.
- `age_group` and `encountertype` are the most frequently null columns.
