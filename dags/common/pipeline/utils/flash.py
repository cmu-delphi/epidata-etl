"""flash: port of the FlaSH anomaly-ranking algorithm (outshines_sparky).

The module ranks each `(signal, geo)` stream by how extreme its newest values
are, compared with the same-day deviations of its sibling geos.
It has no database or Airflow dependency; `flash_task.py` does the I/O.
See docs/FLASH.md for the design and the differences from the original.

Pipeline: `fold_extra_keys` -> `compute_stream_diffs` -> `score_against_groups`
-> `rank_and_filter` -> `build_geo_avg` / `build_signal_counts`.
"""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

import polars as pl

DEFAULT_SIGNAL_SEPARATOR = "::"
# The original gives a geo with no known population the value 2.
MISSING_POPULATION = 2.0


@dataclass(frozen=True)
class FlashConfig:
    """Tunables for one source.

    `step_days` is the spacing of the source's time grid (1 daily, 7 weekly).
    `windows` are candidate anomaly lengths, in steps.
    `rng_seed` is None in production and set in tests.
    """

    step_days: int = 1
    windows: Sequence[int] = (1, 2, 4, 7, 14)
    history_days: int = 60
    scoring_days: int = 14
    score_threshold: float = 0.99
    max_streams: int = 1000
    insurance_sample_n: int = 10
    backfill_geo_types: Sequence[str] = field(default_factory=tuple)
    rng_seed: int | None = None


@dataclass(frozen=True)
class FlashSource:
    """How one pipeline's versioned table maps onto flash.

    `sibling_parents` maps each scored geo type to the geo type that groups
    it (state -> hhs). A value of None makes each geo its own group, for
    levels with too few parents to compare (hhs, census regions).
    Geo types that are not keys are not scored.
    """

    pipeline_id: str
    sibling_parents: Mapping[str, str | None]
    extra_key_cols: Sequence[str] = field(default_factory=tuple)
    excluded_fill_methods: Sequence[str] = field(default_factory=tuple)
    config: FlashConfig = field(default_factory=FlashConfig)


def fold_extra_keys(
    df: pl.DataFrame,
    *,
    signal_col: str = "signal",
    extra_key_cols: Sequence[str] = (),
    separator: str = DEFAULT_SIGNAL_SEPARATOR,
) -> pl.DataFrame:
    """Fold extra stratifying keys into the signal identity.

    `"covid_n_ed"` with age_group `"65+"` becomes `"covid_n_ed::65+"`.
    The original columns stay in the frame.
    """
    if not extra_key_cols:
        return df
    parts = [pl.col(signal_col).cast(pl.Utf8)] + [pl.col(col).cast(pl.Utf8) for col in extra_key_cols]
    return df.with_columns(pl.concat_str(parts, separator=separator).alias(signal_col))


def trim_to_common_frontier(
    df: pl.DataFrame, *, key_cols: Sequence[str], peer_cols: Sequence[str], time_col: str
) -> pl.DataFrame:
    """Drop the dates that most peer streams have not reached yet.

    Peers are the streams with the same `peer_cols` (signal and geo type).
    Their frontier is the median of their newest dates.
    When a source publishes a new period for a few geos first, those geos
    would otherwise be compared with each other only.
    """
    newest = df.group_by(key_cols).agg(pl.col(time_col).max().alias("_newest"))
    frontier = newest.group_by(peer_cols).agg(pl.col("_newest").sort().get(pl.len() // 2).alias("_frontier"))
    return df.join(frontier, on=peer_cols, how="left").filter(pl.col(time_col) <= pl.col("_frontier")).drop("_frontier")


def _densify(
    df: pl.DataFrame, *, key_cols: Sequence[str], time_col: str, value_col: str, step_days: int
) -> pl.DataFrame:
    """Reindex each stream to a dense grid in its own [min, max] range."""
    bounds = df.group_by(key_cols).agg(
        pl.col(time_col).min().alias("_min_date"),
        pl.col(time_col).max().alias("_max_date"),
    )
    dense_index = (
        bounds.with_columns(
            pl.date_ranges(pl.col("_min_date"), pl.col("_max_date"), interval=f"{step_days}d").alias(time_col)
        )
        .explode(time_col, empty_as_null=True)
        .drop("_min_date", "_max_date")
    )
    dense = dense_index.join(df.select(*key_cols, time_col, value_col), on=[*key_cols, time_col], how="left")
    observed = dense.get_column(value_col).is_not_null().sum()
    expected = df.get_column(value_col).is_not_null().sum()
    if observed != expected:
        raise ValueError(
            f"{expected - observed} observations are off the {step_days}-day grid of their stream; "
            "check FlashConfig.step_days"
        )
    return dense


def compute_stream_diffs(
    df: pl.DataFrame,
    *,
    key_cols: Sequence[str],
    time_col: str,
    value_col: str,
    windows: Sequence[int],
    step_days: int = 1,
    weight_col: str | None = None,
) -> pl.DataFrame:
    """Leave-window-out deviation from the stream mean.

    For each stream, window length `w` (in steps) and window start `i`:
    `diff[i, k] = observed[i + k] - mean(stream without [i, i + w))` for k in
    0..w-1, times `log(#observations)` and, with `weight_col`, `log(weight)`.
    A window starts only at an observed value.
    The last step of a stream is never in a window, as in the original, so a
    newest value that is still arriving is not scored.

    Returns a long frame: `key_cols`, `time_col` (the window start),
    `window_days`, `offset` (in steps) and `diff`.
    """
    if not windows:
        raise ValueError("windows must be non-empty")
    if any(window < 1 for window in windows):
        raise ValueError(f"window sizes must be >= 1, got {windows!r}")
    key_cols = list(key_cols)
    # A NaN is a missing value. Polars orders NaN above every number, which
    # would make a stream with a NaN beat every group.
    df = df.with_columns(pl.col(value_col).fill_nan(None)).drop_nulls(value_col)

    dense = _densify(df, key_cols=key_cols, time_col=time_col, value_col=value_col, step_days=step_days).sort(
        [*key_cols, time_col]
    )
    dense = dense.with_columns(
        pl.col(value_col).fill_null(0.0).alias("_filled"),
        pl.col(value_col).is_not_null().cast(pl.Int64).alias("_observed"),
    ).with_columns(
        pl.col("_filled").sum().over(key_cols).alias("_total_sum"),
        pl.col("_observed").sum().over(key_cols).alias("_total_count"),
        pl.int_range(pl.len()).over(key_cols).alias("_position"),
        pl.len().over(key_cols).alias("_length"),
    )

    scale = pl.col("_total_count").cast(pl.Float64).log()
    if weight_col is not None:
        weights = df.select([*key_cols, weight_col]).unique(subset=key_cols, keep="first")
        dense = dense.join(weights, on=key_cols, how="left")
        scale = scale * pl.col(weight_col).cast(pl.Float64).log()
    dense = dense.with_columns(scale.alias("_scale"))

    frames = []
    for window in windows:
        # Sums over [i, i + window), aligned to the window start.
        window_sum = pl.col("_filled").rolling_sum(window_size=window).shift(-(window - 1)).over(key_cols)
        window_count = pl.col("_observed").rolling_sum(window_size=window).shift(-(window - 1)).over(key_cols)
        rest_count = pl.col("_total_count") - window_count
        windowed = dense.with_columns(
            pl.when(rest_count > 0).then((pl.col("_total_sum") - window_sum) / rest_count).alias("_predict")
        )
        offset_cols = [f"_offset_{offset}" for offset in range(window)]
        windowed = windowed.with_columns(
            ((pl.col(value_col).shift(-offset).over(key_cols) - pl.col("_predict")) * pl.col("_scale")).alias(name)
            for offset, name in enumerate(offset_cols)
        ).filter((pl.col("_position") + window <= pl.col("_length") - 1) & pl.col(value_col).is_not_null())
        frames.append(
            windowed.select([*key_cols, time_col, *offset_cols])
            .unpivot(index=[*key_cols, time_col], on=offset_cols, variable_name="_offset_name", value_name="diff")
            .with_columns(
                pl.col("_offset_name").str.strip_prefix("_offset_").cast(pl.Int64).alias("offset"),
                pl.lit(window * step_days, dtype=pl.Int64).alias("window_days"),
            )
            .drop("_offset_name")
        )
    return pl.concat(frames)


def score_against_groups(
    diffs_df: pl.DataFrame,
    sibling_groups_df: pl.DataFrame,
    *,
    key_cols: Sequence[str],
    geo_type_col: str = "geo_type",
    geo_value_col: str = "geo_value",
    group_col: str = "sibling_group",
    time_col: str = "time_value",
    scoring_days: int | None = None,
) -> pl.DataFrame:
    """Score each stream against the other sibling groups of its geo type.

    A cell is one (signal, geo type, window, offset, date).
    In a cell, each sibling group is reduced to its largest absolute diff.
    The score of a stream in the cell is the fraction of the *other* groups
    whose largest diff is smaller than the stream's own absolute diff.
    A HIGH score is more anomalous: 1.0 means the stream beat every other
    group on that day.
    The cell scores are averaged over the observed offsets to give one score
    per (stream, window, date).

    Most flagged rows tie at a score of 1.0, so the result also has `margin`:
    the stream's absolute diff divided by the largest diff of any other
    group, averaged the same way. A margin of 3 means the stream was 3 times
    as extreme as the runner-up group. It orders rows with equal scores.

    `sibling_groups_df` has one row per geo: `geo_type_col`, `geo_value_col`
    and `group_col`.
    `scoring_days` limits which dates are scored: a window start gets a score
    when it is less than `scoring_days` days before the newest window start
    of its signal and geo type. Each signal has its own newest date, so a
    signal that lags the others is still scored. The comparison pool always
    uses every date in `diffs_df`.
    Cells with a single group have nothing to compare and get no score.
    """
    key_cols = list(key_cols)
    geo_cols = [geo_type_col, geo_value_col]
    other_keys = [col for col in key_cols if col not in geo_cols]
    cell_cols = [*other_keys, geo_type_col, "window_days", "offset", time_col]

    membership = sibling_groups_df.select([*geo_cols, group_col]).unique(subset=geo_cols)
    joined = (
        diffs_df.drop_nulls("diff")
        .join(membership, on=geo_cols, how="inner")
        .with_columns(pl.col("diff").abs().alias("_abs"))
    )

    pooled = joined.group_by([*cell_cols, group_col]).agg(pl.col("_abs").max())
    cell_leaders = pooled.group_by(cell_cols).agg(
        pl.col(group_col).sort_by("_abs", descending=True).first().alias("_top_group"),
        pl.col("_abs").max().alias("_top"),
        pl.col("_abs").top_k(2).min().alias("_second"),
    )
    own = joined
    if scoring_days is not None:
        newest_start = pl.col(time_col).max().over([*other_keys, geo_type_col])
        own = joined.filter(pl.col(time_col) > newest_start - pl.duration(days=scoring_days))
    own = (
        own.join(cell_leaders, on=cell_cols, how="left")
        .with_columns(
            pl.when(pl.col(group_col) == pl.col("_top_group"))
            .then(pl.col("_second"))
            .otherwise(pl.col("_top"))
            .alias("_other_max")
        )
        # 0 / 0 is a stream that did not move among groups that did not move.
        .with_columns((pl.col("_abs") / pl.col("_other_max")).fill_nan(0.0).alias("_cell_margin"))
    )

    # One sort replaces a stream-by-group cross join. In a cell sorted by
    # (_abs, _is_pool), the running count of pool rows at a stream row is the
    # number of groups strictly below it. The stream's own group is never
    # below it, so the count already leaves that group out.
    stacked = pl.concat(
        [
            own.select([*cell_cols, geo_value_col, "_abs", "_cell_margin"]).with_columns(
                pl.lit(0, dtype=pl.Int64).alias("_is_pool")
            ),
            pooled.select([*cell_cols, "_abs"]).with_columns(pl.lit(1, dtype=pl.Int64).alias("_is_pool")),
        ],
        how="diagonal",
    ).sort([*cell_cols, "_abs", "_is_pool"])
    cell_scores = (
        stacked.with_columns(
            pl.col("_is_pool").cum_sum().over(cell_cols).alias("_groups_below"),
            pl.col("_is_pool").sum().over(cell_cols).alias("_groups"),
        )
        .filter((pl.col("_is_pool") == 0) & (pl.col("_groups") > 1))
        .with_columns((pl.col("_groups_below") / (pl.col("_groups") - 1)).alias("_cell_score"))
    )
    return cell_scores.group_by([*key_cols, "window_days", time_col]).agg(
        pl.col("_cell_score").mean().alias("score"),
        pl.col("_cell_margin").mean().alias("margin"),
    )


def rank_and_filter(
    scores_df: pl.DataFrame,
    *,
    stream_key_cols: Sequence[str],
    geo_type_col: str = "geo_type",
    geo_value_col: str = "geo_value",
    time_col: str = "time_value",
    score_col: str = "score",
    margin_col: str = "margin",
    config: FlashConfig = FlashConfig(),
) -> pl.DataFrame:
    """Reduce the scores to the ranked list a reviewer reads.

    "Best" below means the highest score, then the highest margin.

    - Keeps the best window per (stream, date).
    - Keeps the rows above `config.score_threshold` of the
      `config.max_streams` best streams.
    - Orders those rows by geo (the geo with the best row first), then best
      row first inside a geo.
    - Appends the best row of every other stream in
      `config.backfill_geo_types`, so a map of those geos is never blank.
    - Splices one "insurance" row into each block of 10 flagged rows, at a
      random position: the best row of a below-threshold stream in a geo
      with no flagged row. That stream is then left out of the backfill. Reviewers should mark these unremarkable;
      it is a check on the ranking and on the reviewers.
    - Adds `reviewed` (always 0, the dashboard owns review state) and a
      1-indexed `rank`.
    """
    stream_key_cols = list(stream_key_cols)
    row_key = [*stream_key_cols, time_col]
    geo_cols = [geo_type_col, geo_value_col]
    rng = random.Random(config.rng_seed)

    quality = [score_col, margin_col]
    best = scores_df.sort(
        [*quality, *row_key, "window_days"], descending=[True, True] + [False] * (len(row_key) + 1)
    ).unique(subset=row_key, keep="first", maintain_order=True)

    top_streams = (
        best.unique(subset=stream_key_cols, keep="first", maintain_order=True)
        .filter(pl.col(score_col) > config.score_threshold)
        .head(config.max_streams)
    )
    flagged = best.join(top_streams.select(stream_key_cols), on=stream_key_cols, how="semi").filter(
        pl.col(score_col) > config.score_threshold
    )
    backfill = best.filter(pl.col(geo_type_col).is_in(list(config.backfill_geo_types))).unique(
        subset=stream_key_cols, keep="first", maintain_order=True
    )
    # `best` is ordered best row first, so its row index ranks rows by quality.
    quality_rank = best.select(row_key).with_row_index("_quality_rank")
    flagged = (
        flagged.join(quality_rank, on=row_key, how="left")
        .with_columns(pl.col("_quality_rank").min().over(geo_cols).alias("_geo_rank"))
        .sort(["_geo_rank", "_quality_rank"])
        .drop("_geo_rank", "_quality_rank")
    )
    # An insurance row is the best row of a stream that is below the threshold,
    # in a geo with no flagged row.
    insurance_pool = (
        best.filter(pl.col(score_col) <= config.score_threshold)
        .unique(subset=stream_key_cols, keep="first", maintain_order=True)
        .join(flagged.select(geo_cols).unique(), on=geo_cols, how="anti")
    )
    n_insurance = min(config.insurance_sample_n, flagged.height // 10, insurance_pool.height)
    insurance = insurance_pool.sample(n_insurance, seed=rng.randint(0, 2**31 - 1)).with_columns(
        # Block b holds rows 10b..10b+9; the row lands before position 1..8.
        pl.Series("_order", [block * 10 + rng.randint(1, 8) - 0.5 for block in range(n_insurance)], dtype=pl.Float64)
    )
    # A stream is in the list once: flagged, insurance or backfill.
    listed_streams = pl.concat([flagged.select(stream_key_cols), insurance.select(stream_key_cols)]).unique()
    backfill = backfill.join(listed_streams, on=stream_key_cols, how="anti")
    ranked = pl.concat([flagged, backfill]).with_columns(pl.int_range(pl.len()).cast(pl.Float64).alias("_order"))
    ranked = pl.concat([ranked, insurance]).sort("_order")

    return ranked.drop("_order").with_columns(
        pl.lit(0, dtype=pl.Int64).alias("reviewed"),
        pl.int_range(1, pl.len() + 1, dtype=pl.Int64).alias("rank"),
    )


def build_geo_avg(
    ranked_df: pl.DataFrame,
    *,
    geo_type_col: str = "geo_type",
    geo_value_col: str = "geo_value",
    score_col: str = "score",
) -> pl.DataFrame:
    """Average score per geo over the ranked list, for map coloring."""
    return ranked_df.group_by([geo_type_col, geo_value_col]).agg(pl.col(score_col).mean().alias("average_score"))


def build_signal_counts(ranked_df: pl.DataFrame, *, signal_col: str = "signal") -> pl.DataFrame:
    """Number of ranked rows per signal."""
    return ranked_df.group_by(signal_col).agg(pl.len().alias("count"))
