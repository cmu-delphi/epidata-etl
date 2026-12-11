# delphi_nssp

NSSP emergency department visit percentages, from two sources: Socrata (`rdmq-nq56`) and the CDC forecast hub GitHub repository.

- `nssp_socrata_asset.py`, `nssp_github_asset.py`: poll each source and write raw files to S3, then emit `nssp_asset` events.
- `nssp_pipeline.py`: on each event, load the file, normalize it to a long table, geomap it (`utils/nssp_tasks.py`), and version it into `nssp_versioned.main`, then emit `nssp_versioned_asset`.
- `nssp_backfill_asset.py`: re-emit asset events for stored files.
- `nssp_nowcast.py`: the `nssp_nowcast` DAG (triggered by `nssp_versioned_asset`) and its backfill DAG.
  `NOWCAST_CONFIGS` in `utils/constants.py`: daily AutoDelphiRF for each signal (the default), and daily DelphiRF for influenza.
  Hhs and census geos have both `zero` and `ave` rows, so every nowcast read filters to `NOWCAST_FILL_METHODS` (`source`, `ave`) from `utils/constants.py`.
- `utils/constants.py`: schema, signal map, geos, and schedules.
- `docs/GEOGRAPHY.md`: NSSP county values are repeated HSA values, and some states (e.g. California) have none. Read it before adding a county-based geography.
