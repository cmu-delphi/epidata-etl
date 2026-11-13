# Writing a raw fix

Scripts here are one-offs: written for the data in front of you, run once, then kept
as a record. Don't build a general tool for a cleanup. Write a script for this case,
and use the shared primitives below for the parts that are easy to get subtly wrong.
Once a script has run, it is frozen (see the root `AGENTS.md`).

## Workflow

1. Look at the data first. Sync the prefix into a local mirror (`etl s3 sync
   prod:<source>/ _local/prod_bucket_mirror/<source>`) and inspect the layout,
   schemas and file counts before deciding what the fix is.
2. Write `YYYY-MM-DD_<source>_<fix>.py` here, with inline `uv` script
   dependencies like the existing scripts. Rename the date prefix to the day it
   was applied.
3. Plan, then apply. Every command defaults to a dry run that prints exactly what
   it would change; `--no-dry-run` applies. Read the plan before applying, and
   check that it matches the layout you saw in step 1.
4. For bucket changes, have the script write a CSV manifest of renames and
   deletes, and apply it with `etl s3 apply-manifest` (mirror first, then prod
   after a backup). The steps are in
   [README.md §Manifests](README.md#manifests).
5. Add a line to [README.md](README.md) saying what the script did.

## Shared primitives

- `tools/raw_fixes/archive_dedup.py`: decides which raw files are duplicates.
  - `file_columns`, `data_hash`: the hash ignores row order and column dtype, so a
    csv and a parquet copy of one snapshot compare equal.
  - `find_duplicate_components`: groups candidate duplicates, including files whose
    columns are a superset of another file's.
  - `plan_keeps`: picks which file to keep in each group. It never deletes a file
    unless the kept file has all of its columns and the same data on them.
  - `2026-06-18_archive_dedup_merge.py` shows these in use.
- `tools/etlkit/s3_sync.py`: comparing and transferring files (`sync`,
  `upload_archive`, `local_md5`, `remote_objects`).
- `etl s3 apply-manifest`: applies a rename/delete manifest after checking each
  key's size and md5. It is safe to rerun.

## Pitfalls the primitives already handle

If you need a new comparison, extend the primitive rather than writing a parallel
version, and add a test for the case.

- **Ambiguous row hashing.** Joining fields with a delimiter lets `"CA|1","00"`
  collide with `"CA","1|00"`. `data_hash` JSON-encodes each row.
- **Type drift between copies.** `"100"` (csv text) and `100.0` (parquet float)
  should match. But ID columns (`fips '06075'`) must stay text, and dates must not
  be cast to epoch numbers. `STRING_COLUMNS` and the temporal-column skip cover this.
- **Deleting data the kept copy lacks.** Two files can match on shared columns and
  disagree on the rest. Union-find links them anyway, so `plan_keeps` re-checks
  each delete against the kept file.
- **Comparing S3 objects by size alone.** Multipart uploads have a non-md5 ETag.
  `s3_sync` recomputes it, and compares `.gz` files by decompressed content when
  only the ETag differs.
- **Keys that escape the destination.** A key with `..` can write outside the sync
  directory; `sync_down` refuses those.
- **A `--delete` that prunes everything.** `sync` refuses a bucket-root destination,
  every direction refuses an empty source, and `sync_down` refuses a destination that
  is the working directory or one of its parents.
- **A mistyped profile.** `parse_location` refuses a bare `name:` that is not a profile,
  so it can't become a local directory named `name:...`.

## Checks a one-off still owns

The primitives don't know your layout. Before applying, check in the script or by eye:

- the tree has the depth and naming the script assumes (e.g. it isn't already
  flattened or half-processed by an earlier run);
- every file the plan deletes or moves is one you expect it to touch;
- reruns are either no-ops or refused.
