"""flash: generic port of the FlaSH anomaly-detection algorithm (outshines_sparky).

Scores each `(signal, geo)` stream for anomalies by comparing its deviation
from trend against how extreme other geos' deviations were that same day.
Ported from `outshines_sparky/prod_run_func.py` (MySQL/pandas/multiprocessing)
to vectorized polars, DB-free like `dp_noise.py` so it's unit-testable --
callers do all Postgres I/O. See docs/FLASH.md for the full writeup.

Pipeline: `compute_stream_diffs` -> `score_against_groups` -> `rank_and_filter`
-> `build_geo_avg` / `build_signal_counts`.

Extra stratifying keys (e.g. pophive's `age_group`) get folded into the
signal identity via `fold_extra_keys` first, so the rest of the algorithm
never needs to know they exist.

Not reproduced from the original: `multiprocessing` (replaced by vectorized
polars) and a bug where its EVD accumulator got appended once per sibling
instead of once per group.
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
    """Tunables for `rank_and_filter`. `rng_seed`: None in production (fresh
    shuffle each run); set in tests for determinism."""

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
    """Fold extra stratifying keys into the signal identity, e.g.
    `"covid_n_ed"` + age_group `"65+"` -> `"covid_n_ed::65+"`. Original
    columns are kept as passthrough metadata. No-op if `extra_key_cols` is
    empty."""
    if not extra_key_cols:
        return df
    parts = [pl.col(signal_col).cast(pl.Utf8)] + [pl.col(c).cast(pl.Utf8) for c in extra_key_cols]
    return df.with_columns(pl.concat_str(parts, separator=separator).alias(signal_col))


# --- stage 1: per-stream diffs -----------------------------------------------


def _densify_daily(df: pl.DataFrame, *, key_cols: Sequence[str], time_col: str, value_col: str) -> pl.DataFrame:
    """Reindex each stream to a dense daily calendar within its own [min, max]
    range, so positional rolling/shift ops below aren't fooled by date gaps."""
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

    For each stream and window length `w`, at every day `i` with an observed
    value: `diff[i, k] = observed[i+k] - mean(stream excluding [i, i+w))` for
    k in 0..w-1, scaled by `log(#observations)` (times `log(weight_col)` if
    given, e.g. population). The last day of each stream's range never
    appears as a window start (guards against a still-arriving final day),
    matching the original.

    Returns a long frame: `key_cols`, `time_col`, `window_days`, `offset`
    (0..window_days-1), `diff`.
    """
    if not windows:
        raise ValueError("windows must be non-empty")
    if any(w < 1 for w in windows):
        raise ValueError(f"window sizes must be >= 1, got {windows!r}")

    weight_lookup = None
    if weight_col is not None:
        # Pulled pre-densify so a reindex-introduced gap day doesn't null it out.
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
        # Keep rows where the window fully fits in-frame and this day's own
        # value is observed. Mid-window NaNs propagate as null diffs instead.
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
    """Pool streams into comparison groups and score each cross-sectionally.

    `sibling_groups_df`: one row per `geo_key_cols` combo, with `group_col`
    (comparison group id, e.g. an HHS region) and `level_col` (grouping
    level, e.g. `"hhs"`) -- `level_col` is in every join key so a state-level
    stream's cross-section never mixes with HHS-level groups.

    Per (non-geo keys, window, offset, date, level): pool `max(abs(diff))`
    per group, then score each stream's own diff as `(# groups exceeding it)
    / (# groups)`. A stream's own group is included in its own cross-section,
    so the most-extreme member of a group scores 0 (nothing exceeds it).
    Averaged over `offset` -> one score per (stream, window, date).

    `scoring_cutoff` restricts which of the stream's own diffs get scored;
    the comparison pool is always built from every date in `diffs_df`.
    """
    geo_key_cols = list(geo_key_cols)
    non_geo_keys = [c for c in key_cols if c not in geo_key_cols]
    # "window_days" not "window": the latter is a reserved SQL keyword.
    cell_cols = [*non_geo_keys, level_col, "window_days", "offset", time_col]

    membership = sibling_groups_df.select([*geo_key_cols, level_col, group_col]).unique()
    joined = diffs_df.join(membership, on=geo_key_cols, how="inner")

    pooled = joined.group_by([*cell_cols, group_col]).agg(pl.col("diff").abs().max().alias("pooled_abs_max"))

    own = joined
    if scoring_cutoff is not None:
        own = own.filter(pl.col(time_col) >= scoring_cutoff)

    # Join on cell_cols alone fans out to one row per (own row, group) --
    # the cross-section -- since `pooled` has one row per (cell, group).
    cross = own.join(pooled, on=cell_cols, how="inner")
    cross = cross.with_columns((pl.col("pooled_abs_max") > pl.col("diff").abs()).alias("_exceeds"))
    cell_scores = cross.group_by([*key_cols, "window_days", "offset", time_col]).agg(
        (pl.col("_exceeds").sum() / pl.len()).alias("_cell_score")
    )
    return cell_scores.group_by([*key_cols, "window_days", time_col]).agg(pl.col("_cell_score").mean().alias("score"))


# --- SQL builders for the two Postgres-side lookups (executed by the caller) -


def sibling_groups_sql(crosswalk_table_name: str, level_to_parent: Mapping[str, str]) -> tuple[str, dict]:
    """(sql, params) for sibling-group membership, from `{crosswalk_table_name}_pairs`.

    One branch per `geo_type -> parent_geo_type` pair; `group` is
    `f"{parent_geo_type}:{parent_value}"`. A geo type absent from
    `level_to_parent` (e.g. "nation") gets no sibling group and is excluded
    from `score_against_groups` scoring.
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
    """(sql, params) for per-geo population, from `{crosswalk_table_name}_geo_pop`
    (the same table `run_geomap` uses; see docs/FLASH.md for why not
    `delphi_population`)."""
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

    - Keeps rows from streams whose max score clears `config.score_threshold`
      (capped at `config.max_streams`), plus one forced row per stream in
      `config.backfill_geo_types` regardless of threshold (e.g. "state", so a
      map view always has a value per state).
    - Carries forward `previous_run_df` rows for signals not recomputed
      this run.
    - Samples up to `config.insurance_sample_n` "insurance" rows from streams
      that didn't make the cut and splices one per ~10-row chunk at a random
      position -- a canary that downstream consumption is still working.
    - Assigns a final 1-indexed `rank`.
    - New rows get `reviewed = 0`; carried-forward rows keep their prior value.
    """
    stream_key_cols = list(stream_key_cols)
    if "reviewed" not in scores_df.columns:
        scores_df = scores_df.with_columns(pl.lit(0, dtype=pl.Int64).alias("reviewed"))
    if scores_df.is_empty():
        considered_signals: set = set()
    else:
        considered_signals = set(scores_df.get_column(signal_col).unique().to_list())

    # Tie-break every sort on the full stream key so rng_seed-determinism
    # doesn't depend on polars' unstable tie order.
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

    # diagonal_relaxed: null-fill rather than require identical schemas
    # across runs.
    full = pl.concat([full, carry_forward], how="diagonal_relaxed")

    # Insurance pool: rows whose geo never made it into `full`, cross-signal,
    # sized to ~10% of the surviving stream count.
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
    """Average score per geo (for a map-coloring view), excluding exact-1.0
    (totally unremarkable) rows. Flat per-`(geo_type, geo_value)` -- no
    cross-level blending like the original's county-map backfill; a future
    dashboard can join this against the geo hierarchy if it needs that."""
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
    """Count of scored rows per signal (the original called this table
    `flash_signal_avg`, but it's a count, not an average)."""
    return scores_df.group_by(signal_col).agg(pl.len().alias("count"))
