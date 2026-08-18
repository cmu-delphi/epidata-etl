"""flash: a generic port of the FlaSH anomaly-detection algorithm (outshines_sparky).

FlaSH scores every univariate `(signal, geo)` stream in a source for
anomalies by comparing each stream's recent deviation from its own trend
against how extreme *other* geos' deviations were on the same day. The
original standalone implementation
(`outshines_sparky/prod_run_func.py`) ran against a bespoke MySQL "flash"
database with pandas + multiprocessing; this module is a vectorized-polars
port meant to be called from a normal Airflow `@task`, kept import-light and
DB-free (like `dp_noise.py`) so it's independently unit-testable -- callers
do all Postgres I/O and pass/receive plain polars DataFrames.

Algorithm (see docs/FLASH.md for the full writeup):

1. `compute_stream_diffs` -- for each stream and each candidate anomaly
   window length `w`, and at every day whose own value is observed, compute
   `observed[i:i+w] - mean(stream excluding [i, i+w))` -- i.e. a leave-window-out
   deviation from trend -- scaled by a per-stream confidence weight
   (log(#observations), optionally times log(population)). Long-format
   output: one row per (stream, window, offset-within-window, date).
2. `score_against_groups` -- pools streams into comparison groups (typically
   "siblings" sharing a parent geography, e.g. all states in the same HHS
   region), takes the max absolute deviation per (group, window, offset,
   date), then scores each stream's own recent deviations against the full
   cross-section of *every* group's pooled value at that same (window,
   offset, date) coordinate. This is deliberately a same-day comparison
   across the whole country (not a comparison to the stream's own history),
   which is what catches pipeline-wide/day-specific artifacts. A LOW score
   means this stream was more extreme than most groups that day; a score of
   1.0 means every group was at least as extreme (unremarkable).
3. `rank_and_filter` -- the `save_upload` port: ranks streams by their max
   score, keeps everything above a threshold (capped at a max count) plus a
   forced "backfill" row per stream in configured geo types (so e.g. a map
   view always has a value for every state), carries forward untouched
   signals from the previous run, splices in a small random sample of
   "insurance" canary rows (a manual QA signal that the pipeline is still
   flowing end to end), and assigns a final display rank.
4. `build_geo_avg` / `build_signal_counts` -- small summary aggregations for
   a map-coloring view and a per-signal activity count.

Extra stratifying keys (e.g. pophive's `age_group`): the algorithm has no
native concept of these. `fold_extra_keys` folds them into the signal
identity (`"signal::age_group_value"`) so each combination is scored as its
own independent stream -- the same `key_cols`-style parameterization
`dp_noise.py` uses, just applied to signal identity instead of a SQL GROUP
BY. Every future DAG with its own extra keys should call this first and
otherwise use the util exactly as pophive does.

Cleaned up (not reproduced) from the original: `multiprocessing` is replaced
by vectorized polars; a bug where the original's per-parent-group EVD
accumulator (`stacked_evd_set`) got appended once per sibling added (instead
of once per group), injecting redundant partial-group values into the
comparison distribution, is not carried forward.
"""

from __future__ import annotations

import random
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field

import polars as pl

DEFAULT_WINDOWS: tuple[int, ...] = (1, 2, 4, 7, 14)
DEFAULT_SIGNAL_SEPARATOR = "::"


@dataclass(frozen=True)
class FlashConfig:
    """Tunables for `rank_and_filter`, mirroring `save_upload`'s hardcoded constants.

    `rng_seed` is new: the original spliced canary rows in with bare
    `random.random()`, which can't be tested deterministically. Leave it
    `None` in production (a fresh shuffle every run, same as the original)
    and set it in tests.
    """

    windows: Sequence[int] = DEFAULT_WINDOWS
    scoring_days: int = 14
    score_threshold: float = 0.99
    max_streams: int = 1000
    insurance_sample_n: int = 10
    backfill_geo_types: Sequence[str] = field(default_factory=tuple)
    rng_seed: int | None = None


# --- extra-key handling ------------------------------------------------------


def fold_extra_keys(
    df: pl.DataFrame,
    *,
    signal_col: str = "signal",
    extra_key_cols: Sequence[str] = (),
    separator: str = DEFAULT_SIGNAL_SEPARATOR,
) -> pl.DataFrame:
    """Fold extra stratifying keys into the signal identity.

    `age_group`, or any other dimension FlaSH has no native concept of,
    becomes part of a composite signal name (`"covid_n_ed::65+"`) so the rest
    of the algorithm treats each combination as its own independent stream --
    it never needs to know `extra_key_cols` exist. The original columns are
    left in place (not dropped), so they're still available as plain
    metadata columns on the output.

    A no-op when `extra_key_cols` is empty, so callers with nothing extra can
    call this unconditionally.
    """
    if not extra_key_cols:
        return df
    parts = [pl.col(signal_col).cast(pl.Utf8)] + [pl.col(c).cast(pl.Utf8) for c in extra_key_cols]
    return df.with_columns(pl.concat_str(parts, separator=separator).alias(signal_col))


# --- stage 1: per-stream diffs -----------------------------------------------


def _densify_daily(df: pl.DataFrame, *, key_cols: Sequence[str], time_col: str, value_col: str) -> pl.DataFrame:
    """Reindex each stream to a dense daily calendar within its own [min, max] date range.

    Rolling/shift operations below are positional, so gaps must become
    explicit nulls first -- otherwise a window would silently span a wider
    calendar range than its `window_size` implies. Mirrors the original's
    `reindex_by_date`.
    """
    bounds = df.group_by(key_cols).agg(
        pl.col(time_col).min().alias("_min_date"),
        pl.col(time_col).max().alias("_max_date"),
    )
    dense_index = (
        bounds.with_columns(pl.date_ranges(pl.col("_min_date"), pl.col("_max_date"), interval="1d").alias(time_col))
        .explode(time_col)
        .drop("_min_date", "_max_date")
    )
    return dense_index.join(df.select(*key_cols, time_col, value_col), on=[*key_cols, time_col], how="left")


def compute_stream_diffs(
    df: pl.DataFrame,
    *,
    key_cols: Sequence[str],
    time_col: str,
    value_col: str,
    windows: Sequence[int] = DEFAULT_WINDOWS,
    weight_col: str | None = None,
) -> pl.DataFrame:
    """Leave-window-out deviation from trend, per stream/window/offset/date.

    For each stream (one row group per `key_cols` combination) and window
    length `w`, at every day `i` whose own value is observed:
        diff[i, k] = observed[i+k] - mean(stream excluding [i, i+w))
    for k in 0..w-1, scaled by a per-stream weight -- `log(#observations)`,
    times `log(weight_col)` if given (e.g. population; higher-confidence
    streams count for more when later pooled into a comparison group).

    The leave-window-out mean is computed in O(n) via
    `(total_sum - windowed_sum) / (total_count - windowed_count)` rather than
    the original's O(n) *recomputation per position* -- same result, no
    `multiprocessing` needed.

    Note the very last day of each stream's date range never appears as a
    window start (`i` only ranges over positions where the whole window
    fits), matching the original -- this drops the single freshest day, which
    reads as a deliberate guard against a still-arriving/incomplete final
    day rather than an oversight, so it's preserved here.

    Returns a long-format frame: `key_cols`, `time_col`, `window_days`,
    `offset` (0..window_days-1), `diff`.
    """
    if not windows:
        raise ValueError("windows must be non-empty")
    if any(w < 1 for w in windows):
        raise ValueError(f"window sizes must be >= 1, got {windows!r}")

    weight_lookup = None
    if weight_col is not None:
        # Pulled from the original (sparse) frame, before densifying -- a gap
        # day introduced by `_densify_daily` would otherwise null out a
        # constant-per-stream value like population.
        weight_lookup = df.select([*key_cols, weight_col]).unique(subset=list(key_cols), keep="first")

    d = _densify_daily(df, key_cols=key_cols, time_col=time_col, value_col=value_col)
    d = d.sort([*key_cols, time_col])
    d = d.with_columns(
        pl.col(value_col).is_not_null().alias("_notnull"),
        pl.col(value_col).fill_null(0.0).alias("_filled"),
    )
    d = d.with_columns(
        pl.col("_filled").sum().over(key_cols).alias("_total_sum"),
        pl.col("_notnull").cast(pl.Int64).sum().over(key_cols).alias("_total_count"),
    )

    scale_expr = pl.col("_total_count").cast(pl.Float64).log()
    if weight_col is not None:
        d = d.join(weight_lookup, on=list(key_cols), how="left")
        scale_expr = pl.col(weight_col).cast(pl.Float64).log() * scale_expr
    d = d.with_columns(scale_expr.alias("_scale"))

    frames = []
    for w in windows:
        trailing_sum = pl.col("_filled").rolling_sum(window_size=w).over(key_cols, order_by=time_col)
        trailing_count = pl.col("_notnull").cast(pl.Int64).rolling_sum(window_size=w).over(key_cols, order_by=time_col)
        dw = d.with_columns(
            trailing_sum.shift(-(w - 1)).over(key_cols, order_by=time_col).alias("_leading_sum"),
            trailing_count.shift(-(w - 1)).over(key_cols, order_by=time_col).alias("_leading_count"),
        )
        dw = dw.with_columns(
            (
                (pl.col("_total_sum") - pl.col("_leading_sum")) / (pl.col("_total_count") - pl.col("_leading_count"))
            ).alias("_predict")
        )
        offset_cols = []
        for k in range(w):
            shifted = pl.col(value_col).shift(-k).over(key_cols, order_by=time_col)
            col_name = f"_offset_{k}"
            dw = dw.with_columns(((shifted - pl.col("_predict")) * pl.col("_scale")).alias(col_name))
            offset_cols.append(col_name)
        # Keep only rows where the whole window fits in-frame (_leading_count
        # non-null) and this day's own value is observed -- matches the
        # original's `diff_mat.loc[~stream.isna(), :]`. Mid-window NaNs
        # (a day inside the window that's missing) are NOT filtered here;
        # they propagate as null diffs and get dropped downstream wherever
        # they'd otherwise poison an aggregate.
        dw = dw.filter(pl.col("_leading_count").is_not_null() & pl.col(value_col).is_not_null())
        long = (
            dw.select([*key_cols, time_col, *offset_cols])
            .unpivot(index=[*key_cols, time_col], on=offset_cols, variable_name="_offset_name", value_name="diff")
            .with_columns(
                pl.col("_offset_name").str.strip_prefix("_offset_").cast(pl.Int64).alias("offset"),
                pl.lit(w, dtype=pl.Int64).alias("window_days"),
            )
            .drop("_offset_name")
        )
        frames.append(long)
    return pl.concat(frames)


# --- stage 2+3: pool into comparison groups, score cross-sectionally --------


def score_against_groups(
    diffs_df: pl.DataFrame,
    sibling_groups_df: pl.DataFrame,
    *,
    key_cols: Sequence[str],
    geo_key_cols: Sequence[str] = ("geo_type", "geo_value"),
    group_col: str = "group",
    level_col: str = "parent_geo_type",
    scoring_cutoff: object | None = None,
    time_col: str = "time_value",
) -> pl.DataFrame:
    """Pool streams into comparison groups and score each one cross-sectionally.

    `sibling_groups_df` has one row per `geo_key_cols` combination present in
    `diffs_df`, plus `group_col` (the comparison group id, e.g. an HHS
    region) and `level_col` (what level that grouping is at, e.g. `"hhs"`).
    `level_col` is part of every join key here so that, say, a state-level
    stream's cross-section only ever pulls in other state-level groups (all
    grouped up to HHS) and never HHS-level groups (grouped up to nation) --
    without it, two unrelated levels sharing a join key by coincidence could
    silently mix into one comparison.

    For each (non-geo key columns, window, offset, date, level): pool
    `max(abs(diff))` per group, then score every stream's own diff at that
    cell as `(# groups whose pooled value exceeds it) / (# groups)`. A
    stream's own group is included in its own cross-section (unexcluded,
    matching the original) -- if a stream IS the most extreme member of its
    own group, its own group's pooled value equals its own |diff|, which
    doesn't count as "exceeding", so it still scores as the extreme case.
    Averaging the per-cell score over `offset` gives one score per
    (stream, window, date).

    `scoring_cutoff`, if given, restricts which of the stream's OWN diffs get
    scored (e.g. only the last `scoring_days`) -- the comparison pool itself
    is always built from every date in `diffs_df`, matching the original
    (the EVD used the full history; only the geo's own recent diffs were
    scored against it).
    """
    geo_key_cols = list(geo_key_cols)
    non_geo_keys = [c for c in key_cols if c not in geo_key_cols]
    # "window" is a reserved SQL keyword (used unquoted, it breaks a bare
    # `CREATE TABLE (window ...)` downstream), hence "window_days" here and
    # throughout the output schema.
    cell_cols = [*non_geo_keys, level_col, "window_days", "offset", time_col]

    membership = sibling_groups_df.select([*geo_key_cols, level_col, group_col]).unique()
    joined = diffs_df.join(membership, on=geo_key_cols, how="inner")

    pooled = joined.group_by([*cell_cols, group_col]).agg(pl.col("diff").abs().max().alias("pooled_abs_max"))

    own = joined
    if scoring_cutoff is not None:
        own = own.filter(pl.col(time_col) >= scoring_cutoff)

    # Plain join (not an aggregate-to-list) on cell_cols alone naturally
    # produces one row per (own stream row, comparison group) -- the
    # cross-section -- since `pooled` has exactly one row per (cell, group).
    cross = own.join(pooled, on=cell_cols, how="inner")
    cross = cross.with_columns((pl.col("pooled_abs_max") > pl.col("diff").abs()).alias("_exceeds"))
    cell_scores = cross.group_by([*key_cols, "window_days", "offset", time_col]).agg(
        (pl.col("_exceeds").sum() / pl.len()).alias("_cell_score")
    )
    return cell_scores.group_by([*key_cols, "window_days", time_col]).agg(pl.col("_cell_score").mean().alias("score"))


# --- SQL builders for the two Postgres-side lookups (executed by the caller) -


def sibling_groups_sql(crosswalk_table_name: str, level_to_parent: Mapping[str, str]) -> tuple[str, dict]:
    """(sql, params) for sibling-group membership, sourced from the geomap crosswalk.

    For each `geo_type -> parent_geo_type` pair, queries
    `{crosswalk_table_name}_pairs` (built by the geomap crosswalk manager DAG)
    for every geo's parent at that level. `group` is
    `f"{parent_geo_type}:{parent_value}"`; folding the level into the group
    id keeps groups from different levels from ever colliding even without
    relying on `parent_geo_type` being carried in every downstream join
    (`score_against_groups` still requires it explicitly, as a second guard).

    A geo type with no entry in `level_to_parent` (e.g. a top-level geo like
    "nation" with no parent) simply gets no sibling group and is excluded
    from `score_against_groups` scoring -- there's nothing to compare it to.
    """
    if not level_to_parent:
        raise ValueError("level_to_parent must be non-empty")
    branches = []
    params: dict = {}
    for i, (geo_type, parent_geo_type) in enumerate(sorted(level_to_parent.items())):
        branches.append(f"""
SELECT %(geo_type_{i})s AS geo_type, from_val AS geo_value, %(parent_{i})s AS parent_geo_type,
       (%(parent_{i})s || ':' || to_val) AS "group"
FROM {crosswalk_table_name}_pairs
WHERE from_type = %(geo_type_{i})s AND to_type = %(parent_{i})s
""")
        params[f"geo_type_{i}"] = geo_type
        params[f"parent_{i}"] = parent_geo_type
    return "\nUNION ALL\n".join(branches), params


def population_sql(crosswalk_table_name: str, geo_types: Collection[str]) -> tuple[str, dict]:
    """(sql, params) for per-geo population, sourced from the geomap crosswalk.

    Reads `{crosswalk_table_name}_geo_pop`, the same table `run_geomap` uses
    for population-weighted rollups -- reliable and already populated, unlike
    `delphi_population`'s per-geo output tables (see docs/FLASH.md).
    """
    if not geo_types:
        raise ValueError("geo_types must be non-empty")
    sql = f"""
SELECT geo_type, geo_val AS geo_value, pop AS population
FROM {crosswalk_table_name}_geo_pop
WHERE geo_type = ANY(%(geo_types)s)
"""
    return sql, {"geo_types": sorted(geo_types)}


# --- stage 4: rank, threshold, backfill, insurance canaries -----------------


def rank_and_filter(
    scores_df: pl.DataFrame,
    previous_run_df: pl.DataFrame | None,
    *,
    stream_key_cols: Sequence[str],
    signal_col: str,
    geo_type_col: str,
    time_col: str,
    score_col: str = "score",
    config: FlashConfig = FlashConfig(),
) -> pl.DataFrame:
    """Port of `save_upload`: rank, threshold, backfill, canary-splice.

    - Ranks streams by their max score within this run.
    - Keeps every row from streams whose max score clears
      `config.score_threshold` (capped at `config.max_streams` streams), plus
      every row from streams whose max score does. Additionally force-includes
      one row (its single highest-scoring day) per stream in any geo type
      listed in `config.backfill_geo_types`, regardless of threshold -- e.g.
      "state" for pophive, so a map view always has a value per state.
    - Carries forward rows from `previous_run_df` for signals *not* present in
      `scores_df` this run (a signal that wasn't recomputed shouldn't vanish
      from the table just because this run didn't touch it).
    - Samples up to `config.insurance_sample_n` "insurance" rows from streams
      that didn't otherwise make the cut, and splices one into every ~10-row
      chunk of the final ranked list at a random position -- a manual QA
      signal: if a canary never shows up downstream, something in the
      pipeline between here and the dashboard broke.
    - Assigns a final 1-indexed `rank` reflecting the row's position after
      splicing (the original's `rank` was 0-indexed; 1-indexed reads more
      naturally as a display rank and is the only difference from source).
    - Stamps a `reviewed = 0` flag on every row newly written this run
      (fresh top/backfill/insurance rows); carried-forward rows keep
      whatever `reviewed` value they already had in `previous_run_df` --
      this is the one field a human dashboard reviewer would hand-set, and a
      signal that wasn't recomputed shouldn't lose that annotation.

    `config.rng_seed` makes the canary splice reproducible in tests; leave it
    `None` in production for a fresh shuffle every run (matching the
    original's bare `random.random()`).
    """
    stream_key_cols = list(stream_key_cols)
    if "reviewed" not in scores_df.columns:
        scores_df = scores_df.with_columns(pl.lit(0, dtype=pl.Int64).alias("reviewed"))
    if scores_df.is_empty():
        considered_signals: set = set()
    else:
        considered_signals = set(scores_df.get_column(signal_col).unique().to_list())

    # Every `.sort(...)` below a `.to_dicts()`/RNG boundary carries the full
    # stream key as a tie-break: polars doesn't guarantee a stable row order
    # for ties (or across joins/group_bys feeding the sort), so without one,
    # `rng_seed`-determinism would depend on incidental execution order.
    sort_desc = [True] + [False] * len(stream_key_cols)
    max_score = scores_df.group_by(stream_key_cols).agg(pl.col(score_col).max().alias("_max_score"))
    top_streams = (
        max_score.filter(pl.col("_max_score") > config.score_threshold)
        .sort(["_max_score", *stream_key_cols], descending=sort_desc)
        .head(config.max_streams)
    )
    top_rows = scores_df.join(top_streams.select(stream_key_cols), on=stream_key_cols, how="inner").filter(
        pl.col(score_col) > config.score_threshold
    )

    backfill_rows = scores_df.clear()
    if config.backfill_geo_types:
        backfill_candidates = scores_df.filter(pl.col(geo_type_col).is_in(list(config.backfill_geo_types)))
        if not backfill_candidates.is_empty():
            backfill_rows = (
                backfill_candidates.sort(score_col, descending=True)
                .group_by(stream_key_cols, maintain_order=True)
                .head(1)
            )

    full = pl.concat([top_rows, backfill_rows], how="diagonal_relaxed").unique(
        subset=[*stream_key_cols, time_col], keep="first"
    )

    carry_forward = previous_run_df.clear() if previous_run_df is not None else scores_df.clear()
    if previous_run_df is not None and not previous_run_df.is_empty():
        carry_forward = previous_run_df.filter(~pl.col(signal_col).is_in(list(considered_signals)))

    # diagonal_relaxed: previous_run_df may carry columns this run's rows
    # don't have yet (or vice versa) -- null-fill rather than require
    # identical schemas across runs.
    full = pl.concat([full, carry_forward], how="diagonal_relaxed")

    # Insurance pool: rows whose geo never made it into `full` at all
    # (cross-signal, matching the original's `geo_key_id not in
    # @full_df.geo_key_id`), sized to ~10% of the surviving stream count.
    geo_value_col = next((c for c in stream_key_cols if c not in (signal_col, geo_type_col)), None)
    insurance_pool = scores_df
    if geo_value_col is not None and not full.is_empty():
        full_geos = full.select(geo_value_col).unique()
        insurance_pool = scores_df.join(full_geos, on=geo_value_col, how="anti")
    n_streams = full.select(stream_key_cols).unique().height if not full.is_empty() else 0
    sample_n = min(config.insurance_sample_n, insurance_pool.height, max(n_streams // 10, 0))
    rng = random.Random(config.rng_seed)
    insurance_rows = []
    if sample_n > 0:
        pool_rows = insurance_pool.sort(stream_key_cols).to_dicts()
        insurance_rows = rng.sample(pool_rows, sample_n)

    ranked = full.sort([score_col, *stream_key_cols], descending=sort_desc).to_dicts()
    spliced = []
    for chunk_start in range(0, len(ranked), 10):
        chunk = ranked[chunk_start : chunk_start + 10]
        canary_idx = chunk_start // 10
        if canary_idx < len(insurance_rows):
            insert_at = rng.randint(1, min(8, len(chunk)))
            chunk = [*chunk[:insert_at], insurance_rows[canary_idx], *chunk[insert_at:]]
        spliced.extend(chunk)

    seen = set()
    deduped = []
    for row in spliced:
        dedup_key = tuple(row[c] for c in (time_col, *stream_key_cols))
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        deduped.append(row)
    for i, row in enumerate(deduped, start=1):
        row["rank"] = i

    if not deduped:
        return full.with_columns(pl.lit(None, dtype=pl.Int64).alias("rank")).clear()
    return pl.DataFrame(deduped)


# --- stage 5: summary tables --------------------------------------------------


def build_geo_avg(
    scores_df: pl.DataFrame,
    *,
    geo_type_col: str = "geo_type",
    geo_value_col: str = "geo_value",
    score_col: str = "score",
) -> pl.DataFrame:
    """Average score per geo, for a map-coloring view.

    Excludes rows scoring exactly 1.0 (every comparison group at least as
    extreme -- the common, uninformative "totally unremarkable" case),
    matching the original's `WHERE fl.score < 1`.

    This is a flat per-`(geo_type, geo_value)` average -- a deliberate
    simplification of the original's county-map-specific multi-level
    backfill (which blended a county's own average with its state/nation
    ancestors' averages so a county-grained map was never blank). Pophive
    has no natural "always render at the finest grain" target and no
    established consumer yet; if the eventual dashboard needs cross-level
    blending, it can join `flash_geo_avg` against the geo hierarchy itself.
    """
    return (
        scores_df.filter(pl.col(score_col) < 1.0)
        .group_by([geo_type_col, geo_value_col])
        .agg(pl.col(score_col).mean().alias("average_score"))
    )


def build_signal_counts(
    scores_df: pl.DataFrame,
    *,
    signal_col: str = "signal",
) -> pl.DataFrame:
    """Count of scored rows per signal.

    The original's `flash_signal_avg` table name is misleading -- it's a
    `COUNT`, not an average (`COUNT(fl.score) as average_score`). This keeps
    the original's purpose (a per-signal activity count) but names it for
    what it is.
    """
    return scores_df.group_by(signal_col).agg(pl.len().alias("count"))
