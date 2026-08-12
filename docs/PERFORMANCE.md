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
| Geomapping, fill-zero (`map_count_like.sql`, `map_rate_like.sql`) | **wide**, all columns as `data_col` in one call | Each column's `SUM(...)` skips its own NULLs independently — an implicit zero-fill per column, no cross-column coupling. This holds for rate-like too: its denominator (total target-geo population) comes from the crosswalk, not the data, so it doesn't couple columns either. One scan aggregates every column; long would scan k× the rows for zero algorithmic gain. |
| Geomapping, fill-ave (`map_*_fill_ave.sql`) | per-column (or long) | The fill-average machinery genuinely couples columns: the WHERE clause requires every `data_col` to be non-NULL (one column's NULL drops the row for all), and the present-geo denominator `SUM(crosswalk.pop)` is shared across columns. `run_geomap` enforces single-column when `missing_fill_ave=True`. |

Corollaries:

- Wide geomapping is only column-independent if `filter_conditions` stays
  **column-agnostic**. A per-signal filter (`data_table.{signal} IS NOT
  NULL`) drops the whole row for every column and re-couples them.
- An all-NULL group makes `SUM` return NULL, not 0. Callers that promise
  zero-fill must COALESCE per column at insert (nickel does; the shared
  template can't, because other pipelines rely on the NULL).
- Ordering is fixed independently of shape: **geomap first, then smooth**.
  They don't commute — smoothing censors windows with too few non-null
  values (`min_required`), and that gate must run on the aggregated
  (denser) series, not per zip/tract (else low-coverage geos collapse to
  zero and spike back: see `calculate_7d_sums` docstrings).

## How we got here (the journey)

1. **Wide smoothing, per-column loop + join.** Each of nickel's 14
   signal×encountertype columns was smoothed in its own
   `smooth_long_table` pass (each re-scaffolding a full calendar), then
   `join_smoothed_columns.sql` recombined them — k disk passes plus a
   k-way join, both expensive on RDS's slow reads. The per-column split
   wasn't arbitrary: smoothing all columns over one shared scaffold would
   have conflated their per-column date grids.
2. **Long smoothing.** Melt once → one window pass with `measure` in
   `partition_cols` → pivot back. One sort instead of k, no join. Then the
   scaffold was pruned to window-reachable dates, cutting the row count
   the window pass drags around. This is where smoothing sits today:
   ~1–2 min per couple-million rows, roughly linear in table size.
3. **Geomapping inherited long — wrongly.** To "keep the format
   consistent," nickel's county geomap melted the normalized table
   (14× rows), geomapped the long table grouped by measure, and pivoted
   back. Benchmarks showed the inheritance was a net loss (numbers below):
   geomapping is a hash-aggregate scan, not a window sort, and
   `map_count_like.sql` already emits one independent `SUM` per column —
   wide multi-column was always available and semantically safe.
4. **Wide geomapping for count-like fill-zero.** One `run_geomap` call
   with `data_col=[...all columns...]`, no melt, no pivot. Numerator/
   denominator pairing happens at insert from the row-aligned wide output.

## Measurements (2026-08-04, nickel, 14.5M-row fixture, local Docker PG)

Fixture: `pull_data_20260724T000000.parquet` = full 203M-row snapshot cut
at `reference_date >= 2026-01-01`. The earlier ~2M fixture was too small to
surface any of these differences — smoothing wins/losses only show at
10M+ rows.

| Task | dev (per-pair loop) | melt→long→pivot | wide single-pass + no-PK long table |
|---|---|---|---|
| county geomap | 150s | 270s (melt 52 + geomap-over-71M-rows 90 + pivot 14 + PK-indexed insert 113) | **30s** |
| other-geos geomap | 164s | 176s | 124s |
| 7d smoothing | 1535s (2-col loop + join) | 603s (melt → 1 pass → pivot → PK-preserving refill) | **487s** (refill → drop-and-rename swap) |
| versioning ingest | ~610s | ~610s | ~615s — now dominates; next bottleneck |

Every variant produced bit-identical versioned output (verified via the
snapshot/compare regression harness on all three runs). The wide+no-PK
county geomap beat its ~135s estimate because dropping the long table's
PK also removed index maintenance from the 20M-row pairing insert.

Other levers, measured or planned:

- The long table's PK index (2.9GB — larger than its 2.5GB heap) is what
  the 113s bulk insert feeds, and the only reason `calculate_7d_sums`
  does a truncate-and-refill instead of a table swap. It existed for the
  acquisition operator, which is gone. Plan: drop it; replace the
  debugging value with a one-time uniqueness check on raw data
  (future validation work).
- `work_mem` (hash-agg spill), UNLOGGED intermediates (skip WAL), and
  drop-PK/bulk-insert/rebuild all matter more than any indexing: every
  step here is a full-scan CTAS or bulk insert — there are no repeated
  lookups for an index to help.

## Per-DAG status

| DAG | Geomap | Smoothing | Notes |
|---|---|---|---|
| nickel | wide single-pass (zip→county), long-by-signal for county→other geos | long, post-geomap, 2 measures (value/denom) | zero-fill enforced at insert; pairs read row-aligned from wide county rows |
| claims | long: melts once after normalize (5 cols incl. denominator), per-geo loop grouped by measure | long, one pass over the same melted table | small data — melt tax is mild, and the table is long anyway for smoothing. If claims grows, adopt nickel's shape: geomap wide first, melt once after, for smoothing only. |
| sleepcycle | long (normalize → DP noise → geomap → smooth) | long | already geomap-first |

The consistency target across DAGs is the **rule**, not the shape: geomap
first (wide when fill-zero, count-like or rate-like), melt exactly once, smooth long,
pivot back only if a downstream consumer needs wide. DAG differences
(denominator pairing, DP noise anchors, column counts) change where the
single melt lands, not the rule.
