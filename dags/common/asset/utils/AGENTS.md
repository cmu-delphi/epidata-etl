# asset/utils

Shared helpers for the asset DAGs that pull raw source files into S3.

- `helper_functions.py`: S3 file name metadata (`S3FileMetadata`), latest-file lookup, and the freshness checks (`check_if_socrata_updated`, `check_if_github_updated`).
- `data_loading.py`: moves data between sources, S3 and Postgres (e.g. `load_from_socrata_to_s3`, which writes deterministic gzip so ETags are comparable).
- `content_hash.py`: hashes parsed rows (from CSV or all-VARCHAR parquet) without some columns. `check_if_socrata_updated(..., exclude_columns=...)` uses it, so a source that publishes the same data again with a new build stamp (NSSP `buildnumber`, NWSS `date_updated`, NCHS `data_as_of`) does not count as an update.
