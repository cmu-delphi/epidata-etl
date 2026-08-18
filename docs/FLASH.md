# flash: anomaly detection for indicator signals

flash (from `outshines_sparky`, always referred to as flash) scores every
univariate `(signal, geo, day)` stream in a source for anomalies and writes
the scores to Postgres, to be picked up by an anomaly dashboard. The
original was a standalone script against a bespoke MySQL database
(`outshines_sparky/prod_run_func.py`); this doc covers the generic
epidata-etl port -- `dags/common/pipeline/utils/flash.py` -- and how a DAG
wires it in.

Pophive is flash's reference integration
(`dags/delphi_pophive/utils/flash_tasks.py`); read it alongside this doc as
the worked example.

## Design overview

The core module is DB-free and pure-polars (same rationale as
`dp_noise.py`): callers do all Postgres I/O and pass/receive plain
DataFrames, which keeps the algorithm independently unit-testable
(`tests/common/test_flash.py`).

1. **`fold_extra_keys`** -- flash natively only understands `(signal, geo,
   time) -> value`. A source with an extra stratifying key (pophive's
   `age_group`; nickel and others have their own) folds it into the
   signal identity (`"covid_n_ed::65+"`) so every combination is scored as
   its own independent stream. The original column stays in the frame as
   plain passthrough metadata. **This is the one function every new
   integration with extra keys must call first** -- the rest of the
   algorithm never needs to know the extra keys exist.

2. **`compute_stream_diffs`** -- for each stream and each candidate anomaly
   window length `w` (default `(1, 2, 4, 7, 14)` days), and at every day
   whose own value is observed, computes a leave-window-out deviation from
   trend:
   ```
   diff[i, k] = observed[i+k] - mean(stream excluding [i, i+w))   for k in 0..w-1
   ```
   scaled by a per-stream confidence weight (`log(#observations)`, times
   `log(population)` if a `weight_col` is given). The very last day of a
   stream's own date range never appears as a window start -- a guard
   against scoring a still-arriving/incomplete final day, preserved from the
   original.

3. **`score_against_groups`** -- pools streams into comparison groups
   (`sibling_groups_df`: which geos share a parent, e.g. states in the same
   HHS region), takes the max absolute deviation per `(group, window, offset,
   date)`, then scores each stream's own recent deviation against the full
   cross-section of *every* group's pooled value at that same coordinate.
   This is deliberately a same-day, cross-country comparison, not a
   comparison to the stream's own history -- it's what catches pipeline-wide
   artifacts (a holiday effect, a reporting delay) that hit many streams on
   the same day. **A LOW score means more extreme; 1.0 means every group was
   at least as extreme (unremarkable).**

4. **`rank_and_filter`** -- the `save_upload` port: ranks streams by max
   score, keeps everything above a threshold (capped at a max count) plus a
   forced "backfill" row per stream in configured geo types (e.g. every
   state, so a map view is never blank), carries forward untouched signals
   from the previous run, splices in a small random sample of "insurance"
   canary rows (manual QA: if a canary never shows up downstream, something
   between here and the dashboard broke), and assigns a final display rank.

5. **`build_geo_avg` / `build_signal_counts`** -- small summary aggregations:
   average score per geo (map coloring) and a per-signal activity count.

### Sibling/comparison groups

Sibling groups come from the geomap crosswalk (`geomap.crosswalk_{version}_pairs`
/ `_geo_pop`), not a source-specific hierarchy file -- `sibling_groups_sql`
and `population_sql` build `(sql, params)` for these two lookups, executed by
the caller via a raw cursor (see "Why a raw cursor" below). A DAG declares a
`geo_type -> parent_geo_type` map (pophive: `{"state": "hhs", "hhs":
"nation"}`); a geo type with no entry (e.g. `"nation"`, top of the hierarchy)
gets no sibling group and is excluded from scoring -- there's nothing to
compare a single national stream to.

### Why a raw cursor, not `pg_hook.get_df(..., parameters=...)`

`sibling_groups_sql`/`population_sql` return named-`%()s`-parameter SQL, the
same convention `dp_noise.py` uses. `PostgresHookDelphi.get_df(...,
parameters=...)` routes those through polars' generic DBAPI executor, which
decides positional-vs-keyword unpacking by introspecting the cursor's
`execute` signature -- psycopg2's `execute` is a C method that doesn't
introspect cleanly, so a multi-key params dict doesn't reliably round-trip
that path. `flash_tasks.py`'s `_fetch_sql` helper executes these via a plain
`cursor.execute(sql, params)` instead, unambiguous and the same pattern
`dp_noise.py`'s own callers already rely on. The large, unparameterized pull
from `{pipeline_id}_versioned.main_latest` doesn't need this -- it has no
named params, so `pg_hook.get_df(sql, df_type="polars")` (no `parameters=`)
is safe as-is.

## Writing a new flash pipeline

1. Add to the source's `constants.py`:
   - `FLASH_EXTRA_KEY_COLS` -- extra stratifying keys to fold into the signal
     identity (`[]` if none).
   - `FLASH_SIBLING_PARENTS` -- `{geo_type: parent_geo_type}` for every geo
     type the source publishes that should be scored (omit a geo type to
     exclude it from scoring, e.g. a top-level "nation").
   - `FLASH_BACKFILL_GEO_TYPES` -- geo types that always get a forced row
     regardless of threshold (`[]` if none needed).
   - `FLASH_HISTORY_DAYS`, plus the three output table name/column-type
     constants (`FLASH_SCORES_TABLE`/`FLASH_GEO_AVG_TABLE`/
     `FLASH_SIGNAL_COUNTS_TABLE` and their `..._COLUMN_TYPES`).
   - Any source-specific pre-filtering the "current state" query needs (e.g.
     pophive excludes its `zero`-fill-method variant -- see
     `FLASH_EXCLUDED_FILL_METHODS`).
2. Add a `@task(pool="postgres_pool")` in the source's `utils/*_tasks.py`
   (`flash_score_pophive_table` is the template): resolve
   `crosswalk_table_name`, pull the source's published data, call
   `fold_extra_keys` -> `compute_stream_diffs` -> `score_against_groups` ->
   `rank_and_filter` -> `build_geo_avg`/`build_signal_counts`, then
   `write_polars_df_to_postgres(..., mode="drop-create")` each of the three
   output tables.
3. Wire the task into the DAG after versioning (`main_latest` needs to
   reflect this run's data) and before cleanup.
4. Add a wiring test mirroring `tests/delphi_pophive/test_flash_tasks.py` --
   the algorithm itself doesn't need re-testing per source (that's
   `tests/common/test_flash.py`'s job); a new source's test should cover its
   own schema/column-name assumptions against a real Postgres.

## Output tables

Each source gets three tables of its own, under its own schema, fully
rebuilt (DROP + CREATE) every run:

- **`{schema}.flash_scores`**: `key_cols...` (signal with extra keys folded
  in, geo_type, geo_value, plus original extra-key columns as passthrough),
  `time_value`, `window_days`, `value`, `score`, `reviewed`, `rank`. Note the
  column is `window_days`, not `window` -- the latter is a reserved SQL
  keyword and breaks an unquoted `CREATE TABLE`.
- **`{schema}.flash_geo_avg`**: `geo_type`, `geo_value`, `average_score`.
- **`{schema}.flash_signal_counts`**: `signal`, `count`.

Carry-forward (rows for signals not recomputed this run) works despite the
DROP + CREATE because `rank_and_filter` reads the previous run's
`flash_scores` *before* it's dropped and folds untouched rows back in.

## What's simplified vs. the original

- **No `multiprocessing`**: replaced by vectorized polars (a closed-form
  `O(n)` leave-window-out mean via rolling sums, instead of the original's
  per-position recomputation).
- **No county-map-specific multi-level backfill**: the original's
  `flash_county_avg` blended a county's own average score with its
  state/nation ancestors' averages so a county-grained map was never blank.
  `build_geo_avg` is a flat per-`(geo_type, geo_value)` average -- pophive
  has no natural "always render at the finest grain" target, and there's no
  dashboard consumer yet to design the blend against. If a future dashboard
  needs it, join `flash_geo_avg` against the geo hierarchy directly.
- **Dropped dead columns**: the original's `flash_dict` schema included
  `epimetric_id`, `rolling_mean`, `rolling_var`, `historical_revisions` --
  declared but never populated anywhere in the visible algorithm code. Not
  reproduced.
- **One accumulator bug not carried forward**: the original's per-parent-group
  pooling step (`stacked_evd_set`) appended once per sibling *added* to a
  group instead of once per group, injecting redundant partial-group values
  into the comparison distribution. `score_against_groups` pools each group
  exactly once.
- **`rng_seed`**: new. The original spliced insurance/canary rows with bare
  `random.random()`, which can't be tested deterministically.
  `FlashConfig.rng_seed` is `None` in production (fresh shuffle every run,
  matching the original) and settable in tests.

## Population source

The original scaled deviations by `log(population)` from a static
`geo_dim_pop.csv`. This port uses `geomap.crosswalk_{version}_geo_pop`
instead -- the same table `run_geomap` already relies on for
population-weighted rollups, confirmed populated. `delphi_population`'s
output was considered and rejected: its per-geo tables are written through
`write_polars_df_to_postgres` with a Python-`list`-as-table-name bug (no
identifier escaping), and its one cleanly-created table
(`population.population_yearly`) doesn't appear to be populated by any task
in that DAG. Neither is safe to depend on today.
