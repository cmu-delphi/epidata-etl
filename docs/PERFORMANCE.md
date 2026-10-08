# Performance: long vs. wide table shapes

This records the decisions (and the journey to them) around long vs. wide
table formats for the two heavy per-pipeline transforms: **smoothing** and
**geomapping**. We re-litigated these choices several times; this is the
stopping point. See docs/SMOOTHING.md for smoothing usage details; a future
docs/GEOMAPPING.md can absorb the geomapping half if it grows.

## The rule

**Shape follows the operator.** Melting a k-column wide table to long
multiplies the row count by k and materializes it to disk (slow on RDS), so
the melt tax is only worth paying when the operator's *semantics* require
long format:

| Operator | Shape | Why |
|---|---|---|
| Smoothing (`smooth_long_table.sql`) | **long**, one pass, measure as a partition column | Each column needs its own gap-fill scaffold and `min_required` presence gate over its own non-null dates. A shared wide row grid smashes the per-column scaffolds together; long turns per-column semantics into per-partition semantics, which window functions handle natively. |
| Geomapping, fill-zero (`map_count_like.sql`, `map_rate_like.sql`) | **wide**, all columns as `data_col` in one call | Each column's `SUM(...)` skips its own NULLs independently, which is an implicit zero-fill per column with no cross-column coupling. This holds for rate-like too: its denominator (total target-geo population) comes from the crosswalk, not the data, so it doesn't couple columns either. One scan aggregates every column; long would scan k× the rows for zero algorithmic gain. |
| Geomapping, fill-ave (`map_*_fill_ave.sql`) | per-column (or long) | The fill-average machinery genuinely couples columns: the WHERE clause requires every `data_col` to be non-NULL (one column's NULL drops the row for all), and the present-geo denominator `SUM(crosswalk.pop)` is shared across columns. `run_geomap` enforces single-column when `missing_fill_ave=True`. |

Corollaries:

- Wide geomapping is only column-independent if `filter_conditions` stays
  **column-agnostic**. A per-signal filter (`data_table.{signal} IS NOT
  NULL`) drops the whole row for every column and re-couples them.
- An all-NULL group makes `SUM` return NULL, not 0. Callers that promise
  zero-fill must COALESCE per column at insert (nickel does; the shared
  template can't, because other pipelines rely on the NULL).
- Ordering is fixed independently of shape: **geomap first, then smooth**.
  They don't commute: smoothing censors windows with too few non-null
  values (`min_required`), and that gate must run on the aggregated
  (denser) series, not per zip/tract (else low-coverage geos collapse to
  zero and spike back: see `dags/delphi_nickel/docs/README.md` § Step
  ordering).

## How we got here (the journey)

1. **Wide smoothing, per-column loop + join.** Each of nickel's 14
   signal×encountertype columns was smoothed in its own
   `smooth_long_table` pass (each re-scaffolding a full calendar), then
   `join_smoothed_columns.sql` (since removed) recombined them: k disk passes plus a
   k-way join, both expensive on RDS's slow reads. The per-column split
   wasn't arbitrary: smoothing all columns over one shared scaffold would
   have conflated their per-column date grids.
2. **Long smoothing.** Melt once → one window pass with `measure` in
   `partition_cols` → pivot back. One sort instead of k, no join. Then the
   scaffold was pruned to window-reachable dates, cutting the row count
   the window pass drags around. This is where smoothing sits today:
   ~1–2 min per couple-million rows, roughly linear in table size.
3. **Geomapping wrongly inherited long.** To "keep the format
   consistent," nickel's county geomap melted the normalized table
   (14× rows), geomapped the long table grouped by measure, and pivoted
   back. Benchmarks showed the inheritance was a net loss (numbers below):
   geomapping is a hash-aggregate scan, not a window sort, and
   `map_count_like.sql` already emits one independent `SUM` per column.
   Wide multi-column was always available and semantically safe.
4. **Wide geomapping for count-like fill-zero.** One `run_geomap` call
   with `data_col=[...all columns...]`, no melt, no pivot. Numerator/
   denominator pairing happens at insert from the row-aligned wide output.

## Measurements (2026-08-04, nickel, 14.5M-row fixture, local Docker PG)

Fixture: `pull_data_20260724T000000.parquet` = full 203M-row snapshot cut
at `reference_date >= 2026-01-01`. The earlier ~2M fixture was too small to
surface any of these differences. Smoothing wins/losses only show at
10M+ rows.

| Task | dev (per-pair loop) | melt→long→pivot | wide single-pass + no-PK long table |
|---|---|---|---|
| county geomap | 150s | 270s (melt 52 + geomap-over-71M-rows 90 + pivot 14 + PK-indexed insert 113) | **30s** |
| other-geos geomap | 164s | 176s | 124s |
| 7d smoothing | 1535s (2-col loop + join) | 603s (melt → 1 pass → pivot → PK-preserving refill) | **487s** (refill → drop-and-rename swap) |
| versioning ingest | ~610s | ~610s | ~615s, now dominates; next bottleneck |

Every variant produced bit-identical versioned output (verified via the
snapshot/compare regression harness on all three runs). The wide+no-PK
county geomap beat its ~135s estimate because dropping the long table's
PK also removed index maintenance from the 20M-row pairing insert.

Other levers, measured or planned:

- The long table has no PK: index maintenance (a 2.9GB index vs. a 2.5GB
  heap) dominated the bulk geomap insert and the smoothing refill before it
  was dropped, and nothing reads it by key. A one-time uniqueness check on
  raw data replaces its debugging value (future validation work).
- `work_mem` (hash-agg spill), UNLOGGED intermediates (skip WAL), and
  drop-PK/bulk-insert/rebuild all matter more than any indexing: every
  step here is a full-scan CTAS or bulk insert. There are no repeated
  lookups for an index to help.
- The geomap templates end with an `ORDER BY` for physical locality in the
  versioning table, but it is best-effort. Smoothing usually runs later and
  does not keep the order, and versioning's many UPDATEs write new row
  versions elsewhere in the heap (Postgres MVCC), so most of the locality is
  lost by the time rows land.

## Measurements (2026-09-30 and 2026-10-02, nickel, full 264M-row snapshot, local Docker PG)

On dev (RDS), with 11 backfill runs in flight at once, each run spent 3-5 hours in pull, shrink, and normalize before geomapping started.
Profiling a full snapshot (`20260814`) locally found one cause per step.
Each fix was checked against the old path's output on the same input.
The 2026-10-02 column is one Airflow run, end to end, with every change below.
The 2026-09-30 column mixes runs: the county geomap ran with autovacuum contention, and smoothing was measured outside Airflow.
A quartz backfill shared the local Postgres on both days.
The DP one-pass (`noise_measure_rows`) is in its own PR; the measurements below include it, and nickel switches to it in a follow-up.

| Task | before (dev) | 2026-09-30 | 2026-10-02 | output check |
|---|---|---|---|---|
| pull + shrink + normalize | 2039s | 276s | 329s | bit-identical (11.4M rows) |
| county geomap | 654s | 744s | 392s | same logic |
| DP noise | 1959s | 383s | 422s | bit-identical (56.8M rows) |
| other-geos geomap | >3794s (killed after 6 of 7 geos) | 2190s (87.6M rows out) | 869s (3.6M rows out) | ~1e-13 relative (float sum order) |
| 7d smoothing | >5712s (killed, unfinished) | 1977s (87.6M rows) | 228s (3.6M rows) | bit-identical (3.2M-row subset); per series |
| percent | not reached | not reached | 9s | |
| versioning ingest | not reached | not reached | 741s (3.59M rows; the local table already held 22.3M rows from earlier runs) | |
| whole run | >4h, never finished | never finished | 3012s (50 min) | |

What changed, by step:

- **Normalize in DuckDB, before Postgres.**
  Only ~6% of raw rows survive normalization (264M -> 16M): most are raw encountertype codes or pre-cutoff dates.
  The old path loaded every row, `DELETE`d most of them (13 min locally, 30-127 min on RDS), then rewrote the rest about ten times.
  `normalize_nickel_parquet.sql` now runs as the loader's `select_sql` over the downloaded parquet, so only normalized wide rows reach Postgres.
  `write_parquet_file_to_postgres` gained the `select_sql` option for this.
- **DP noise in one pass** (separate PR).
  `noise_long_table` emits a `<signal>_noise_var` row per noised row, so nickel built a 113M-row CTE, sorted it twice, and merge-joined it back onto the county rows to recover `denom` and a per-signal constant.
  `noise_measure_rows` draws the same noise (same key, fold, and Laplace term) in one scan, with the variance as a column.
  The county-table index existed only for the old self-join, so it is gone (256s to build).
- **State-nested geos aggregate the state table.**
  hhs, census region/division, and nation nest exactly in states (crosswalk weight 1).
  Aggregating ~2.6M state rows instead of ~57M county rows takes ~10s per geo instead of ~400s.
  The values differ from the county path only in float summation order.
- **Wide smoothing.**
  value, denom, and noise_var always share one presence pattern in nickel, so the shared-scaffold wide smoother gives the same output as melt -> smooth -> pivot.
  Long melted ~88M rows into ~263M before smoothing.
- **Autovacuum off on write-once intermediates.**
  An insert-triggered autovacuum of the 57M-row county table ran during the reads that followed and roughly doubled them.
  The county, noised, and all-geos tables now set `autovacuum_enabled = false` and are `ANALYZE`d by hand where a join needs stats.
  Measured 2026-10-02: county geomap 744s -> 392s, and the county -> msa/hrr/state geomaps ran ~40% faster with the noised table no longer vacuumed under them.
- **Only published series are smoothed.**
  `postprocess_to_percent.sql` publishes the four uncensored geos plus the keep-list series: ~6,300 of the ~293,000 series the geomaps produce.
  `nickel_geomapping_other_geos` now applies the same filter when it builds the all-geos table, so smoothing and the percent step see 3.6M rows instead of 88M.
  Smoothing partitions by series, so no published value changes (`test_series_are_independent`).
  Seeding the all-geos table went from 305s to 14s and smoothing from 1977s to 228s.
- **DuckDB capped at 1GB, load task on the `s3-to-sql` queue.**
  The normalize aggregate fills whatever `memory_limit` it gets: 2.0GB peak at 2GB, 1.1GB at 1GB, out of memory at 512MB, ~17s at 4 threads either way.
  The queue runs one task per worker, so the load does not share a worker's memory.

Tried and dropped:

- **Dropping the geomap `ORDER BY`** made the msa geomap slower (772s vs 399s).
  Without the sort, the planner picks a hash aggregate that spills at `work_mem = 16MB`.
- **Raising `work_mem`** could not be measured locally: 256MB with parallel workers exceeds Docker's 64MB `/dev/shm`.
  Benchmark it on RDS before changing the shared template.

Remaining hot spots (2026-10-02 run): the county -> msa/hrr/state geomaps (231s, 330s, 241s) each scan the 57M noised rows, and versioning ingest (741s) is now the largest single step.
Smoothing took 220s on 3.6M rows where a 3.2M-row subset took 33s in isolation; not investigated.

## Per-DAG status

| DAG | Geomap | Smoothing | Notes |
|---|---|---|---|
| nickel | wide single-pass (zip→county), long-by-signal for county→other geos (state-nested geos from state) | wide, post-geomap, published series only, 3 value columns (value/denom/noise_var) sharing one presence pattern | zero-fill enforced at insert; pairs read row-aligned from wide county rows; normalize runs in DuckDB before load |
| claims | long: melts once after normalize (5 cols incl. denominator), per-geo loop grouped by measure | wide, one pass over all 5 columns (shared scaffold) | the data is small, so the melt tax is mild. If claims grows, adopt nickel's shape: geomap wide first, melt once after, for smoothing only. |
| sleepcycle | long (normalize → DP noise → geomap → smooth) | long | already geomap-first |

The consistency target across DAGs is the **rule**, not the shape: geomap
first (wide when fill-zero, count-like or rate-like), melt exactly once, smooth long,
pivot back only if a downstream consumer needs wide. DAG differences
(denominator pairing, DP noise anchors, column counts) change where the
single melt lands, not the rule.
