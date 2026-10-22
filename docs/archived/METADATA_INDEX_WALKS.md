# Metadata index walks (parked)

Status: parked, not implemented in this repo. The incremental metadata tables
(`include/sql/common/versioning/metadata.sql`) are what we run. This note records
an alternative in case we revisit it: drop the `metadata_<table>_*` tables
entirely and have cast-api derive the discovery sets (signals, geo types, report
times, reference times, coverage) directly from the versioned table with
recursive-CTE index walks.

Sources: cast-api change `pxunlqutrrzo` ("derive discovery metadata from index
walks instead of matviews"), cast-api `docs/metadata-index-walks.md` and
`_local/index-walk.md`, and measurements on dev (PG 18.3, RDS on EBS) on
2026-10-01.

## The idea: recursive-CTE index walks

A "loose index scan": each step seeks the smallest key tuple greater than the
previous one, so the cost scales with the number of distinct tuples, not with
table size. Postgres has no native loose index scan for `DISTINCT`, so we
emulate one with a recursive CTE:

```sql
WITH RECURSIVE d AS (
    (SELECT t.signal FROM nhsn_versioned.main t
     WHERE t.geo_type = 'state'                  -- optional equality filters
     ORDER BY t.signal LIMIT 1)
    UNION ALL
    SELECT n.* FROM d, LATERAL (
        SELECT t.signal FROM nhsn_versioned.main t
        WHERE t.geo_type = 'state' AND (t.signal) > (d.signal)
        ORDER BY t.signal LIMIT 1
    ) n
)
SELECT DISTINCT signal FROM d ORDER BY signal;
```

How cast-api used it (`build_key_walk_cte` / `build_key_walk_query` in
`src/query.py` on that change):

- **Walk any column list.** The walked columns must be a prefix of some btree
  index once the equality filters are applied, or every step degrades to a sort.
  To list a column that is not a leading index column, walk a longer prefix and
  let `DISTINCT` collapse the extra columns (e.g. walk `(signal, geo_type)` to
  list geo types).
- **Coverage** (per-signal min/max reference time): walk distinct signals, then
  probe `MIN(time_value)` and `MAX(time_value)` per signal, one seek each.
- **Reference range:** plain `MIN/MAX(time_value)`, one descent each, once a
  `time_value`-leading index exists.
- **Report range:** take raw `MIN/MAX(report_ts_nominal_start)` from the index,
  then probe the boundary day for the stamps the noon shift can reorder (MIN: if
  the raw min is a midnight stamp, also probe the next raw stamp and keep the
  earlier served value; MAX: if the raw max is not midnight, probe for that day's
  midnight stamp, which is served at noon). This took 14.6 ms on claims
  outpatient_ov and 4.5 ms on nhsn.
- Responses were cached per DAG, keyed on the latest pipeline run.

What it buys: no metadata tables to maintain on ingest, no rebuilds after
migrations that edit versioned rows, and no lock contention between ingest and
readers. What it costs: several extra indexes on every large versioned table, and
query latency that depends on index shape, skew, and vacuum state (see Gotchas).

## Index changes

Put the walked column first and the equality filters after it. PG 18 skip scan
then answers `walked_col > $prev AND signal = $x` with one descent per distinct
value of the walked column and no heap reads, however skewed the data is.

| Index | Condition on primary key | Serves |
|---|---|---|
| `(signal, time_value)` | has `signal` and `time_value` | today's per-signal reference-time walk; `time_value` is fifth in the PK, so the PK can't serve it (18 ms vs. minutes on nssp) |
| `(report_ts_nominal_start, signal)` | has `signal` | report_times walks with or without a signal; report range; every existing report_ts filter (same leading column) |
| `(time_value, signal, geo_type)` | has all three | reference_times walks, reference range, geo_signals MIN/MAX probes, archive `signal + time range` with no geo filter |

Target end state: the two composites replace `(report_ts_nominal_start)` and
`(signal, time_value)`.

Where they would go in this repo:

- `include/sql/common/versioning/initialize.sql`: `CREATE INDEX IF NOT EXISTS`
  next to the existing `report_ts_nominal_start/end` indexes, guarded by Jinja
  checks on `params.primary_keys`.
- `build_versioning_indices` in `dags/common/pipeline/task_groups/versioning.py`:
  `_create_index_locked` calls with the same conditions, and matching
  `DROP INDEX IF EXISTS` lines in the index-drop path so backfills still drop them.
- A migration that drops the metadata relations. Discover them from `pg_class`
  (`relkind IN ('m', 'r')`, name `^metadata_.+_(time_value|all_versions|other_keys|coverage_crossref)$`
  in `%_versioned` schemas) so it handles both matviews and the converted tables.
  Also delete `metadata.sql`, `metadata_keys` from every pipeline's constants,
  the `_inserted` temp table in `ingest-insert.sql`, the `refresh_metadata_tables`
  utility DAG, and the metadata section of `include/sql/migrations/AGENTS.md`.
- A migration that builds the indexes on existing tables with
  `CREATE INDEX CONCURRENTLY IF NOT EXISTS` (outside `BEGIN/COMMIT`), so the first
  post-deploy ingest does not build them inline under the versioning DDL lock.
  The small tables (flusurv, fluview_*, rvdss) can be built non-concurrently.

Rollout order (each step is safe on its own):

1. cast-api report range fix (works with today's indexes).
2. Add both composites on every versioned table, next to the existing indexes,
   and to `initialize.sql`.
3. cast-api switches to `time_value` walks: reference_times without a signal
   walks `time_value` alone; the reference range becomes plain `MIN/MAX`.
4. Drop `(signal, time_value)` and `(report_ts_nominal_start)`, and remove them
   from `initialize.sql` so `IF NOT EXISTS` stops recreating them.
5. Vacuum after bulk loads.

Rollback for steps 2 and 3 is dropping the new indexes or reverting cast-api.

## Gotchas

- **LIMIT 1 with a heap filter.** If a walk step checks a column that is not in
  the index, the planner assumes matches are evenly spread. On skewed data it
  reads heap rows until it finds one, and on EBS each read is a random I/O. This
  caused the dev 504s: `claims_outpatient_ov_pct_ari_other` starts in 2022-08 but
  report times start in 2020-05, so walking `(report_ts_nominal_start)` and
  filtering `signal` on the heap read two years of rows for the first step.
  Rare geo types (census_division ≈ 0.05% of rows, nation) did the same to the
  per-signal `MIN/MAX(time_value)` probes on `(signal, time_value)`.
- **Visibility map.** Index-only scans skip the heap only on all-visible pages.
  On dev: claims 100%, nhsn 83%, nwss 15%, nssp 2.1%. Autovacuum's insert
  trigger needs about 0.2 × reltuples new rows, and the count resets on restart
  (it did on 2026-09-15), so it won't catch up on its own. Run
  `VACUUM (ANALYZE)` after bulk loads, or lower
  `autovacuum_vacuum_insert_scale_factor` on the large tables.
- **Missing `(signal, time_value)`** on flusurv, fluview_* and rvdss: their walks
  sorted on every step.
- **Pair walks don't scale.** reference_times with no filter walked every
  `(signal, time_value)` pair: about 102K descents on nhsn (7 s, 6.3 s of it cold
  reads, 66K heap fetches from the stale VM). Walking `time_value` alone needs
  the `time_value`-leading index.
- **Order of index drops.** Don't drop `(signal, time_value)` before cast-api
  switches to the `time_value` walk: the pair walk has no other index and times
  out (> 60 s with the old indexes hidden).
- **Report range over an expression.** `MIN/MAX` over the noon-shift `CASE`
  expression can't use an index, so it was a full parallel index-only scan
  (25M entries on nhsn; minutes on claims). Fixed with the boundary probes above.
- **The archive query got slower cold** with the new indexes present
  (signal + 28-day range, no geo: 47 → 506 ms cold, ~1.4 ms warm). Watch for
  planner choices like this on non-metadata queries.
- **Bloat hides as slowness.** nssp on dev had ~494M rows (64 GB heap), not
  ~100M: ~95% came from a 2026-06-22/23 backfill run without clearing
  `pipeline_runs`, and ~62% of consecutive versions per key had identical values.
  Claims' 2B rows were real (values shift on every delivery). Check
  versions-per-key before blaming the index layout.
- **Build cost.** About 65 s per composite on nhsn (25M rows,
  `maintenance_work_mem = 1GB`); estimated 1.5–3 h per index and 60–90 GB for
  both on claims outpatient_ov. A concurrent build waits for every long-running
  transaction on the database (e.g. an audit-table migration).
- **Matviews block column ALTERs.** The metadata matviews depend on the key
  columns, so the ENUM migration in `tools/etl_utils.py` had to drop them first.
  Plain tables or no metadata relations at all avoid this.
- **Walk prefix requirement.** A walk over columns that aren't an index prefix
  (after equality filters) silently becomes a sort per step. Check with
  `EXPLAIN` for every new query shape.

## Measurements

Proposed layout, local PG 18 synthetic test with skewed data (no EBS latency):

| case | current | proposed |
|---|---|---|
| report_times, late-starting signal | `(report_ts)`: 8M rows filtered, 753 ms | `(report_ts, signal)`: 202 descents, 3 ms |
| MIN(tv) for signal + rare late geo_type | `(signal, tv)`: 24K heap rows filtered | `(tv, signal, geo_type)`: 17 descents, index-only |
| all reference times | pair walk: 20K descents, 72 ms | tv walk: 1K descents, 6 ms |

`(signal, …)`-leading indexes were ~2× faster on the filtered case (1 ms vs 3 ms),
but they are extra indexes and leave unfiltered walks at signals × values.

nhsn on dev after `VACUUM (ANALYZE)`, both composites added next to the old
indexes. EXPLAIN ANALYZE execution ms, first run (coldest) / second run; tool:
cast-api `tools/speedtests/metadata/walk_explain.py` (`--hide-index` previews
plans without an index):

| case | before | new indexes added | old ones hidden |
|---|---|---|---|
| report_times one signal | 3840 / 74 | 212 / 1.3 | 1.3 / 1.3 |
| report_times all | 1123 / 1.0 | 416 / 2.0 | 1.3 / 1.2 |
| geo_signals rare geo_type (nation) | 5101 / 97 | 11 / 11 | 694 / 12 |
| geo_signals geo_type (census_division) | 1456 / 14 | 11 / 8.5 | 8.7 / 8.5 |
| reference_times all, pair walk | 1140 / 610 | 885 / 614 | timeout (> 60 s) |
| reference_times all, tv walk | timeout | 297 / 1.7 | 324 / 1.7 |
| reference range, pair-walk based | 11 / 8 | 8 / 18 | 430 / 81 |
| reference range, plain MIN/MAX | 1037 / 1327 | 0.1 / 0.0 | 0.1 / 0.1 |
| report range (old expression MIN/MAX) | 2574 / 1416 | 1948 / 1911 | 1569 / 1803 |
| archive signal + 28-day range, no geo | 47 / 1.5 | 506 / 1.4 | 332 / 1.3 |

The planner picked the new indexes where they help even with the old ones
present, and the report_ts composite fully covered the single-column index.
Target was about 5 s cold for every metadata query on claims.
