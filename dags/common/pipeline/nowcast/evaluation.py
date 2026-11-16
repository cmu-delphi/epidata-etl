"""Pure data-transformation helpers for nowcast evaluation.

All functions are Altair/marimo-free and accept/return polars DataFrames so
they can be called from the evaluation notebook, the render tool, and unit tests.
"""

import logging
from datetime import date

import polars as pl

log = logging.getLogger(__name__)

REL_METRICS: dict[str, str] = {
    "rel_wis": "wis",
    "rel_log_wis": "log_wis",
}

JOIN_COLS: list[str] = ["signal", "report_time", "reference_time", "geo_type", "geo_value"]

NULL_NOWCASTERS: frozenset[str] = frozenset({"null", "null_fill_forward"})


def build_scores(
    raw_scores: pl.DataFrame,
    null_nowcasters: frozenset[str] | set[str] = NULL_NOWCASTERS,
    exclude_geos: list[tuple[str, str]] | None = None,
) -> pl.DataFrame:
    """Add model column, backfill missing log columns, and apply geo exclusion."""
    backfill = {col: pl.lit(None, dtype=pl.Float64) for col in ("log_wis",) if col not in raw_scores.columns}
    scores = raw_scores.with_columns(
        model=pl.when(pl.col("nowcaster").is_in(list(null_nowcasters)))
        .then(pl.col("nowcaster"))
        .otherwise(pl.col("nowcaster") + "/" + pl.col("artifact_id").str.slice(0, 8)),
        **backfill,
    )
    if exclude_geos:
        excl = [{"geo_type": gt, "geo_value": gv} for gt, gv in exclude_geos]
        scores = scores.filter(~pl.struct("geo_type", "geo_value").is_in(excl))
    return scores


def restrict_to_common_support(scores: pl.DataFrame, join_cols: list[str] = JOIN_COLS) -> pl.DataFrame:
    """Keep, for each (signal, geo_type, horizon), the keys that every model scoring that horizon has.

    A model is any value of ``model``, including the null nowcasts. A model
    without scores at a horizon does not limit that horizon, so models that
    nowcast fewer lags are still compared at the lags they have.
    """
    scored = scores.filter(pl.col("wis").is_not_null())
    horizon_group = ["signal", "geo_type", "horizon"]
    models_per_horizon = scored.group_by(horizon_group).agg(pl.col("model").n_unique().alias("_n_models"))
    common_keys = (
        scored.group_by([*join_cols, "horizon"])
        .agg(pl.col("model").n_unique().alias("_n_key_models"))
        .join(models_per_horizon, on=horizon_group)
        .filter(pl.col("_n_key_models") == pl.col("_n_models"))
        .select([*join_cols, "horizon"])
    )
    return scored.join(common_keys, on=[*join_cols, "horizon"], how="semi")


def compute_support_table(all_scores: pl.DataFrame, compared_scores: pl.DataFrame, geo_type: str) -> pl.DataFrame:
    """Count the scored and the compared keys per (model, signal, lag) for one geo type.

    Returns columns: model, signal, lag, n_scored, n_compared, pct_compared.
    """
    group = ["model", "signal", "horizon"]

    def count(frame: pl.DataFrame, name: str) -> pl.DataFrame:
        return (
            frame.filter(pl.col("geo_type") == geo_type, pl.col("wis").is_not_null())
            .group_by(group)
            .agg(pl.len().alias(name))
        )

    return (
        count(all_scores, "n_scored")
        .join(count(compared_scores, "n_compared"), on=group, how="left")
        .with_columns(
            pl.col("n_compared").fill_null(0),
            lag=-pl.col("horizon"),
        )
        .with_columns(pct_compared=(100 * pl.col("n_compared") / pl.col("n_scored")).round(1))
        .select(["model", "signal", "lag", "n_scored", "n_compared", "pct_compared"])
        .sort(["signal", "lag", "model"])
    )


def compute_cross_lag_data(
    scores: pl.DataFrame,
    metric: str,
    geo_type: str,
    model_config_lookup: pl.DataFrame,
    null_nowcasters: frozenset[str] | set[str] = NULL_NOWCASTERS,
    rel_metrics: dict[str, str] = REL_METRICS,
    stat: str = "mean",
    join_cols: list[str] = JOIN_COLS,
) -> pl.DataFrame:
    """Aggregate scores by (model, signal, horizon) for a cross-lag chart.

    Returns columns: model, signal, horizon, lag, val, config.
    """
    pre_filter = [pl.col("horizon").is_not_null(), pl.col("geo_type") == geo_type]

    if metric in rel_metrics:
        base_col = rel_metrics[metric]
        null_vals = scores.filter(
            pl.col("nowcaster") == "null",
            pl.col("geo_type") == geo_type,
            pl.col(base_col).is_not_null(),
            pl.col(base_col) > 0,
        ).select([*join_cols, pl.col(base_col).alias("_null_val")])
        model_scores = scores.filter(
            *pre_filter,
            pl.col("nowcaster") != "null",
            pl.col(base_col).is_not_null(),
        ).join(null_vals, on=join_cols, how="inner")
        if stat == "median":
            data = (
                model_scores.group_by("model", "signal", "horizon")
                .agg(
                    pl.col(base_col).median().alias("_model"),
                    pl.col("_null_val").median().alias("_null"),
                )
                .with_columns(val=pl.col("_model") / pl.col("_null"))
                .drop("_model", "_null")
            )
        else:
            data = (
                model_scores.group_by("model", "signal", "horizon")
                .agg(
                    pl.col(base_col).sum().alias("_model"),
                    pl.col("_null_val").sum().alias("_null"),
                )
                .with_columns(val=pl.col("_model") / pl.col("_null"))
                .drop("_model", "_null")
            )
    else:
        agg_fn = pl.col(metric).mean() if stat == "mean" else pl.col(metric).median()
        data = (
            scores.filter(*pre_filter, pl.col(metric).is_not_null())
            .group_by("model", "signal", "horizon")
            .agg(agg_fn.alias("val"))
        )

    return data.with_columns(lag=-pl.col("horizon")).sort("lag").join(model_config_lookup, on="model", how="left")


def compute_cross_geo_data(
    scores: pl.DataFrame,
    metric: str,
    geo_type: str,
    model_config_lookup: pl.DataFrame,
    rel_metrics: dict[str, str] = REL_METRICS,
) -> pl.DataFrame:
    """Aggregate scores by (model, geo_value) for a geo heatmap.

    Returns columns: model, geo_value, mean_val, std_val, config.
    """
    if metric in rel_metrics:
        base_col = rel_metrics[metric]
        null_vals = scores.filter(
            pl.col("geo_type") == geo_type,
            pl.col("nowcaster") == "null",
            pl.col(base_col).is_not_null(),
            pl.col(base_col) > 0,
        ).select([*JOIN_COLS, pl.col(base_col).alias("_null_val")])
        data = (
            scores.filter(
                pl.col("geo_type") == geo_type,
                pl.col("nowcaster") != "null",
                pl.col(base_col).is_not_null(),
            )
            .join(null_vals, on=JOIN_COLS, how="inner")
            .group_by("model", "geo_value")
            .agg(
                pl.col(base_col).sum().alias("_sum_model"),
                pl.col("_null_val").sum().alias("_sum_null"),
                pl.col(base_col).std().alias("std_val"),
            )
            .with_columns(mean_val=pl.col("_sum_model") / pl.col("_sum_null"))
            .drop("_sum_model", "_sum_null")
        )
    else:
        data = (
            scores.filter(pl.col("geo_type") == geo_type, pl.col(metric).is_not_null())
            .group_by("model", "geo_value")
            .agg(
                pl.col(metric).mean().alias("mean_val"),
                pl.col(metric).std().alias("std_val"),
            )
        )
    return data.sort("geo_value").join(model_config_lookup, on="model", how="left")


def compute_joint_over_time_data(
    scores: pl.DataFrame,
    metric: str,
    geo_type: str,
    model_config_lookup: pl.DataFrame,
) -> pl.DataFrame:
    """Aggregate scores by (model, report_time, signal) for a time-series chart.

    Returns columns: model, report_time, signal, mean_val, config.
    """
    return (
        scores.filter(pl.col("geo_type") == geo_type, pl.col(metric).is_not_null())
        .group_by("model", "report_time", "signal")
        .agg(pl.col(metric).mean().alias("mean_val"))
        .sort("report_time")
        .join(model_config_lookup, on="model", how="left")
    )


def compute_coverage_data(
    coverage_data: pl.DataFrame,
    model_config_lookup: pl.DataFrame,
    geo_type: str,
    coverage_horizons: list[int] | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Compute global reliability and per-geo ACE from coverage_data.

    Returns (global_coverage, ace_by_geo).
    global_coverage columns: model, signal, horizon, lag, quantile_level, config, global_coverage, total_obs.
    ace_by_geo columns: model, signal, geo_type, geo_value, config, ace.

    If coverage_data is empty, returns empty DataFrames with those schemas.
    coverage_horizons: horizons to include (e.g. [0, -2, -4, -8]); None includes all.
    """
    _global_schema = {
        "model": pl.String,
        "signal": pl.String,
        "horizon": pl.Int32,
        "lag": pl.Int32,
        "quantile_level": pl.Float64,
        "config": pl.String,
        "global_coverage": pl.Float64,
        "total_obs": pl.Int64,
    }
    _ace_schema = {
        "model": pl.String,
        "signal": pl.String,
        "geo_type": pl.String,
        "geo_value": pl.String,
        "config": pl.String,
        "ace": pl.Float64,
    }
    if coverage_data.is_empty():
        return pl.DataFrame(schema=_global_schema), pl.DataFrame(schema=_ace_schema)

    horizon_filter = pl.col("horizon").is_in(coverage_horizons) if coverage_horizons is not None else pl.lit(True)
    joined = coverage_data.filter(horizon_filter).join(model_config_lookup, on="model", how="left")

    global_coverage = (
        joined.group_by(["model", "signal", "horizon", "quantile_level", "config"])
        .agg(
            (pl.col("empirical_coverage") * pl.col("n_obs")).sum().alias("_w"),
            pl.col("n_obs").sum().cast(pl.Int64).alias("total_obs"),
        )
        .with_columns(
            global_coverage=pl.col("_w") / pl.col("total_obs"),
            lag=(-pl.col("horizon")).cast(pl.Int32),
        )
        .drop("_w")
        .sort(["lag", "quantile_level"])
        .select(list(_global_schema.keys()))
    )

    ace_by_geo = (
        joined.with_columns(abs_err=(pl.col("empirical_coverage") - pl.col("quantile_level")).abs())
        .group_by(["model", "signal", "geo_type", "geo_value", "config"])
        .agg(pl.col("abs_err").mean().alias("ace"))
        .filter(pl.col("geo_type") == geo_type)
        .select(list(_ace_schema.keys()))
    )

    return global_coverage, ace_by_geo


def build_fan_wide(
    preds_df: pl.DataFrame,
    context_series: pl.DataFrame,
) -> pl.DataFrame:
    """Pivot prediction quantiles wide and merge in context rows.

    preds_df: predictions for one model+geo_type, already signal-filtered by caller.
    context_series: matching context rows (truth/as_of values) for the same model+geo_type.

    Returns wide_extended with columns:
      facet_label, geo_value, reference_time, true_value, as_of_value, q05, q10, ..., q95.
    """
    if preds_df.is_empty():
        return pl.DataFrame()

    plot_df = preds_df.with_columns(
        facet_label=(
            "geo="
            + pl.col("geo_value")
            + " | origin="
            + pl.col("report_time").cast(pl.String)
            + " | rWIS="
            + pl.col("mean_rwis").round(3).cast(pl.String)
        )
    )

    wide = plot_df.with_columns(
        q_col=(
            pl.lit("q") + (pl.col("quantile_level") * 100).round(0).cast(pl.Int32).cast(pl.String).str.pad_start(2, "0")
        )
    ).pivot(
        on="q_col",
        index=["facet_label", "geo_value", "reference_time", "true_value", "as_of_value"],
        values="value",
        aggregate_function="first",
    )

    q_cols = [c for c in wide.columns if c.startswith("q") and c[1:].isdigit()]

    if context_series.is_empty():
        return wide

    geo_origin_facet_map = plot_df.select(["geo_value", "report_time", "facet_label"]).unique()
    existing_dates = wide.select(["facet_label", "geo_value", "reference_time"])
    context_rows = (
        context_series.join(geo_origin_facet_map, on=["geo_value", "report_time"], how="inner")
        .select(["facet_label", "geo_value", "reference_time", "true_value", "as_of_value"])
        .unique(subset=["facet_label", "geo_value", "reference_time"])
        .join(existing_dates, on=["facet_label", "geo_value", "reference_time"], how="anti")
        .with_columns([pl.lit(None, dtype=wide.schema[c]).alias(c) for c in q_cols])
        .select(wide.columns)
    )
    return pl.concat([wide, context_rows], how="vertical")


def select_fan_pairs(
    pair_rank: pl.DataFrame,
    per_geo_rank: pl.DataFrame,
    available_pairs: pl.DataFrame,
    revision_by_pair: pl.DataFrame,
    col: str,
    descending: bool = False,
    nn: int = 2,
    min_gap_days: int = 28,
) -> pl.DataFrame:
    """Select up to nn (report_time, geo_value) pairs for fan chart display.

    pair_rank: per-origin aggregate stats; must have report_time + col columns.
    per_geo_rank: per-(report_time, geo_value) stats with geo_rwis, mean_wis, mean_ae.
    available_pairs: report_time + geo_value combinations that have predictions.
    revision_by_pair: report_time + geo_value + max_abs_revision.
    col: ranking column; one of mean_rwis, mean_wis, mean_ae, max_abs_revision.

    Returns DataFrame with columns [report_time, geo_value], at most nn rows,
    with all selected origin_dates at least min_gap_days apart.
    """
    _col_map = {"mean_rwis": "geo_rwis", "mean_wis": "mean_wis", "mean_ae": "mean_ae"}

    ranked_origins = (
        pair_rank.filter(pl.col(col).is_not_null())
        .sort(col, descending=descending)
        .with_row_index("_origin_rank")
        .select(["report_time", pl.col(col).alias("_origin_val"), "_origin_rank"])
    )

    if col == "max_abs_revision":
        per_geo_src = revision_by_pair.select(
            ["report_time", "geo_value", pl.col("max_abs_revision").alias("_geo_val")]
        )
    else:
        geo_col = _col_map[col]
        per_geo_src = per_geo_rank.select(["report_time", "geo_value", pl.col(geo_col).alias("_geo_val")])

    candidates = (
        per_geo_src.join(ranked_origins, on="report_time")
        .join(available_pairs, on=["report_time", "geo_value"])
        .with_columns(_dist=(pl.col("_geo_val") - pl.col("_origin_val")).abs())
        .sort(["_origin_rank", "_dist"])
        .unique(subset=["report_time"], keep="first")
        .sort("_origin_rank")
        .select(["report_time", "geo_value"])
    )

    selected_rows: list[dict] = []
    selected_dates: list[date] = []
    for row in candidates.iter_rows(named=True):
        dt = row["report_time"]
        if all(abs((dt - sd).days) >= min_gap_days for sd in selected_dates):
            selected_rows.append(row)
            selected_dates.append(dt)
            if len(selected_rows) >= nn:
                break

    return pl.DataFrame(selected_rows, schema=candidates.schema) if selected_rows else candidates.head(0)
