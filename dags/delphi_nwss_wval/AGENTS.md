# delphi_nwss_wval

Ingests the CDC Wastewater Viral Activity Level (WVAL) dataset ([atcp-73re](https://data.cdc.gov/Public-Health-Surveillance/CDC-Wastewater-Viral-Activity-Level-for-SARS-CoV-2/atcp-73re/about_data)).
Each Friday CDC republishes the full weekly history of site-level WVAL for SARS-CoV-2, Influenza A, and RSV.

## Files

- `nwss_wval_socrata_asset.py` — polls Socrata, writes `nwss_wval/<date>/wval_<ts>.csv.gz` to S3, emits `CONST.ASSET`.
- `nwss_wval_backfill_asset.py` — re-emits asset events for existing S3 files.
- `nwss_wval_pipeline.py` — consumes `CONST.ASSET`: loads the raw file, runs `include/sql/nwss_wval/parse_wval_table.sql` into a long table, then versions it into `nwss_wval_versioned.main`.
- `utils/constants.py` — dataset id, pathogen-to-signal map, long table and versioning schema, geomap settings.
- `utils/nwss_wval_tasks.py` — `nwss_wval_geomapping` (builds the run's sewershed crosswalk and aggregates) and `validate_sewershed_coverage`.

## Output

One row per `(signal, geo_type, geo_value, week_end)`.
Signals are `<disease>_wval`, with the disease names from `delphi_nwss`.
Sewershed `geo_value` is the site id without the `ID:` prefix, so it joins to the `delphi_nwss` sewershed geo_value.
Value columns are `value` (WVAL) and `wval_category`, which only sewershed rows have.

## Geomapping

`include/sql/nwss_wval/build_sewershed_pairs.sql` builds a `_pairs` table for each run from `geomap.nwss_sewershed_crosswalk` (built by `delphi_nwss`) and the static county -> msa and county -> state pairs.
The `population_served` weights come from `geomap.nwss_sewershed_population`, which both `delphi_nwss` and this pipeline update with `include/sql/common/sewershed/upsert_sewershed_population.sql`.
The merge keeps the latest-dated value per sewershed (larger value on a tie), so the result does not depend on run order.
All steps use the common rate-like, average-filled geomap:

1. sewershed -> msa and sewershed -> hsa_nci, weighted by `population_served`. State does not use hsa_nci.
2. sewershed -> msa_state piece -> state. Pieces are weighted by census population, so msas that cross state lines do not mix states.
3. state -> nation, hhs, census_region, census_division.

Non-metro counties are in the crosswalk's per-state `900xx` pseudo-msas.
83 counties have no hsa_nci (all of PR, plus 02063, 02066, 02158, 46102, 51019); their share of a sewershed's weight goes to no hsa_nci.
Jurisdictions that the crosswalk does not have (GU, VI, AS, MP, ...) get one `territory_<state>` piece, so they have a state value but no msa or nation contribution.
`validate_sewershed_coverage` fails if a sewershed reaches no piece.
