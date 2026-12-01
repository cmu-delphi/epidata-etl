# delphi_nndss

NNDSS weekly case counts of notifiable diseases, from Socrata (`x9gk-5huc`).
The pipeline DAG has no schedule yet (tagged under construction).

- `nndss_socrata_asset.py`: polls Socrata, writes raw files to S3, and emits `nndss_asset` events.
- `nndss_pipeline.py`: on each event, loads the file, normalizes it, geomaps it, and versions it into `nndss_versioned.main`.
- `utils/nndss_tasks.py`:
  - `normalize_nndss_table` runs `include/sql/nndss/normalize_nndss_table.sql`: one row per jurisdiction, disease and MMWR week.
    An empty count flagged `-` is 0; other flags (`U`, `N`, `NN`, `NP`) are missing.
    New York excludes New York City in the source, so the present parts of the two are summed.
    Names take the crosswalk's `state_name` spelling, because the source is upper case for 2022-2024 and title case after.
  - `nndss_geomapping` maps state names to `GEOS` with ave-fill. `SOURCE_GEOS` (state) map one to one and are labelled `source`.
- `utils/constants.py`: schema, geos, excluded territories, schedules.

Tests are in `tests/delphi_nndss/`.
