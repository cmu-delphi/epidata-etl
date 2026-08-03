-- Pull the full source table. The archive in S3 is deliberately a complete,
-- replayable copy of the source: a narrow view can always be re-derived from a
-- wide archive, never the reverse. Windowing is the pipeline's job (see
-- TIME_WINDOW_DAYS in constants.py). A full scan here is ~300 MB, a fraction
-- of a cent per pull, so partition pruning isn't worth the lost history.
SELECT * FROM {{ params.table }};
