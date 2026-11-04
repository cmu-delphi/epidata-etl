# Legacy data

Scripts that rebuild the replay files for the fluview and flusurv pipelines from the
legacy system. Both pipelines replay these files through their backfill assets
(`dags/delphi_fluview/`, `dags/delphi_flusurv/`); the READMEs there explain the replay
rules (keying, `EXCLUDED_PULLS`, `source_date`). This file covers the inputs and the
order of the steps.

Everything the scripts read or write is git-ignored:

- `data/duckfile.db`: local DuckDB copy of the prod MySQL tables `epidata.fluview` and
  `epidata.flusurv`. `copy_fluview.py` and `copy_flusurv.py` each drop and recreate only
  their own table. Both need the `EPIDATA_PROD_*` env vars.
- `_local/flu_data_archive.tar.gz`: the legacy FluView zips from prod
  `driver/flu_data_archive/`, last pull 2026-08-14.
- `_local/flu_data_since_0814.tar.gz`: the newer zips from prod `driver/flu_data/`
  (issues 202630 to 202634), built on prod with:

      cd driver
      find flu_data \( -name share -o -name flu_data_archive \) -type d -prune -o \
        -type f -newermt '2026-08-14 14:00' -print0 \
        | tar --null -czvf flu_data_since_0814.tar.gz -T -

- Output goes to `_local/prod_bucket_mirror/<source>/`, laid out like the bucket.

## FluView

    # Issues up to 201739 come from the MySQL table.
    (cd tools/legacy_data && uv run copy_fluview.py)
    uv run python tools/legacy_data/fluview_to_pseudo_raw.py --max-issue 201739

    # Issues 201740 to 202631 come from the full archive.
    uv run python tools/legacy_data/fluview_archive_to_raw.py \
      --archive _local/flu_data_archive.tar.gz --min-issue 201740

    # Later issues come from the newer tarball. Use `--min-issue 202632` exactly:
    # the tarball holds only part of 202631, which would be re-keyed to its first
    # pull inside the tarball instead of 2026-08-14.
    uv run python tools/legacy_data/fluview_archive_to_raw.py \
      --archive _local/flu_data_since_0814.tar.gz --min-issue 202632

The archive keeps 15 to 25 pulls per issue. The tool keeps one. For 449 issues from 201740
onward, the first and last complete pulls had identical CSVs. Seven differ: 202053, 202139,
202218, 202410 and 202511 (CDC filled in placeholders or revised counts mid-week, so the last
pull is right), 201839, and 202536 (excluded, see `EXCLUDED_PULLS` in
`fluview_archive_to_raw.py`).

## FluSurv

    (cd tools/legacy_data && uv run copy_flusurv.py)
    uv run python tools/legacy_data/flusurv_to_pseudo_raw.py --max-issue 202632 --dry-run
    uv run python tools/legacy_data/flusurv_to_pseudo_raw.py --max-issue 202632

Files are keyed by each row's `release_date`. Issues that share a release date are folded
into one file, the highest issue winning on collisions, and the tool prints which ones.
`--max-issue 202632` is the last issue legacy holds: its cron stopped capturing GRASP loads
after 2026-08-14, so newer data comes only from the live asset.

## Pushing to a bucket

    uv run tools/etl.py s3 sync _local/prod_bucket_mirror/fluview <profile>:fluview/ --no-dry-run

Dry run is the default. Do not add `--delete`: the bucket prefix also holds files the live
assets wrote, and those have no local copy.
