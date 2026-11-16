"""Data assembly for nowcast evaluation notebooks.

Pure polars transform helpers are testable standalone.  ``assemble_evaluation_data``
wraps the DB reads and calls them in sequence, accepting any object with
``.get_polars_df(sql, parameters=None)`` and ``.get_first(sql, parameters=None)``
— both ``PostgresHookDelphi`` and the thin adapter in
``tools/render_nowcast_eval.py`` satisfy this interface.
Bulk reads go through ``get_polars_df`` (Arrow), not ``get_records``.
"""

from dataclasses import dataclass
from datetime import timedelta

import polars as pl

from dags.common.pipeline.nowcast.scoring_exclusions import (
    STALE_KEY_SCHEMA,
    check_data_latency,
    compared_rows_clause,
    stale_keys_sql,
)

_SCORE_JOIN_COLS: list[str] = ["signal", "report_time", "reference_time", "geo_type", "geo_value"]
_ASOF_BY_COLS: list[str] = ["signal", "geo_type", "geo_value", "reference_time"]
_PARTITION_COLS: list[str] = ["nowcaster", "artifact_id", "signal", "geo_type"]
# One fan pair. geo_type is part of the key because geo_value is not unique across
# geo types (e.g. '1' is an hhs region, a census region and a census division).
_PAIR_KEY: list[str] = ["nowcaster", "artifact_id", "report_time", "geo_type", "geo_value"]

# include/sql/nowcasting/score_table_ddl.sql
_SCORE_SCHEMA: dict = {
    "signal": pl.String,
    "report_time": pl.Date,
    "reference_time": pl.Date,
    "horizon": pl.Int32,
    "geo_type": pl.String,
    "geo_value": pl.String,
    "wis": pl.Float64,
    "ae_median": pl.Float64,
    "l1_calibration": pl.Float64,
    "log_wis": pl.Float64,
}
# include/sql/nowcasting/null_score_ddl.sql
_NULL_SCORE_SCHEMA: dict = {
    "signal": pl.String,
    "report_time": pl.Date,
    "reference_time": pl.Date,
    "horizon": pl.Int32,
    "geo_type": pl.String,
    "geo_value": pl.String,
    "null_wis": pl.Float64,
    "null_log_wis": pl.Float64,
    "null_data_available": pl.Boolean,
}
# prediction tables: {nowcaster}_{artifact_id} — DDL in nowcast/delphi-api-nowcasters/R/db.R
_PRED_SCHEMA: dict = {
    "signal": pl.String,
    "report_time": pl.Date,
    "reference_time": pl.Date,
    "horizon": pl.Int32,
    "geo_type": pl.String,
    "geo_value": pl.String,
    "quantile_level": pl.Float64,
    "value": pl.Float64,
}
# {pipeline}_versioned.main — DDL in include/sql/common/versioning/initialize.sql
_VERSIONED_SCHEMA: dict = {
    "signal": pl.String,
    "reference_time": pl.Date,
    "geo_type": pl.String,
    "geo_value": pl.String,
    "value": pl.Float64,
    "rts": pl.Date,
}
# include/sql/nowcasting/truth_query.sql
_TRUTH_SCHEMA: dict = {
    "signal": pl.String,
    "reference_time": pl.Date,
    "geo_type": pl.String,
    "geo_value": pl.String,
    "true_value": pl.Float64,
}
# include/sql/nowcasting/versioning_summary.sql
_VERSIONING_SCHEMA: dict = {
    "signal": pl.String,
    "geo_type": pl.String,
    "geo_value": pl.String,
    "reference_date": pl.Date,
    "n_revisions": pl.Int64,
    "rel_spread": pl.Float64,
    "weeks_to_final": pl.Int64,
}


@dataclass
class EvaluationData:
    scores: pl.DataFrame
    versioning: pl.DataFrame
    predictions: pl.DataFrame
    context_data: pl.DataFrame
    coverage: pl.DataFrame
    annotated_configs: list[dict]
    stale_keys: pl.DataFrame


# ---------------------------------------------------------------------------
# Pure polars helpers
# ---------------------------------------------------------------------------


def merge_score_frames(
    model_scores: pl.DataFrame,
    zero_null_df: pl.DataFrame | None,
    ff_null_df: pl.DataFrame | None,
) -> pl.DataFrame:
    """Concatenate model scores with null and fill-forward null scores."""
    frames = [model_scores]
    if zero_null_df is not None:
        frames.append(zero_null_df)
    if ff_null_df is not None:
        frames.append(ff_null_df)
    if len(frames) == 1:
        return frames[0]
    return pl.concat(frames, how="diagonal_relaxed")


def asof_join_versioned(
    query_dates: pl.DataFrame,
    versioned_df: pl.DataFrame,
    by_cols: list[str] = _ASOF_BY_COLS,
) -> pl.DataFrame:
    """Backward as-of join: for each row find the most recent versioned value with rts <= report_time."""
    return (
        query_dates.sort(by_cols + ["report_time"])
        .join_asof(
            versioned_df.sort(by_cols + ["rts"]),
            left_on="report_time",
            right_on="rts",
            by=by_cols,
            strategy="backward",
        )
        .rename({"value": "as_of_value"})
    )


def compute_pair_scores(
    scores: pl.DataFrame,
    all_preds: pl.DataFrame,
    model_nowcasters: set[str],
    partition_cols: list[str] = _PARTITION_COLS,
) -> pl.DataFrame:
    """Compute mean_rwis/wis/ae per fan pair (``_PAIR_KEY``) for fan pair selection.

    Qualifiers: median prediction > 1 and at least 2 distinct horizons scored.
    mean_rwis = sum(model wis) / sum(null wis) over matched rows.
    """
    nonzero_medians = all_preds.filter(pl.col("quantile_level") == 0.5, pl.col("value") > 1).select(_PAIR_KEY).unique()
    null_wis_per_row = scores.filter(
        pl.col("nowcaster") == "null",
        pl.col("null_data_available").is_null() | pl.col("null_data_available"),
        pl.col("wis").is_not_null(),
        pl.col("wis") > 0,
    ).select([*_SCORE_JOIN_COLS, pl.col("wis").alias("null_wis")])
    return (
        scores.filter(pl.col("nowcaster").is_in(list(model_nowcasters)), pl.col("wis").is_not_null())
        .join(nonzero_medians, on=_PAIR_KEY)
        .join(null_wis_per_row, on=_SCORE_JOIN_COLS)
        .group_by(["nowcaster", "artifact_id", "report_time", "geo_value", "signal", "geo_type"])
        .agg(
            pl.col("wis").mean().alias("mean_wis"),
            pl.col("ae_median").mean().alias("mean_ae"),
            pl.col("wis").sum().alias("_sum_wis"),
            pl.col("null_wis").sum().alias("_sum_null"),
            pl.col("horizon").n_unique().alias("n_horizons"),
        )
        .with_columns(mean_rwis=pl.col("_sum_wis") / pl.col("_sum_null"))
        .drop("_sum_wis", "_sum_null")
        .filter(pl.col("n_horizons") >= 2)
    )


def compute_revision_ranks(
    revision_aoi: pl.DataFrame,
    truth_df: pl.DataFrame,
    pair_scores: pl.DataFrame,
    partition_cols: list[str] = _PARTITION_COLS,
) -> pl.DataFrame:
    """Compute max absolute revision per fan pair and rank within each partition.

    Nation-level (geo_value='us') excluded since it rarely revises.
    """
    revision_max = (
        revision_aoi.join(truth_df, on=["signal", "reference_time", "geo_type", "geo_value"], how="left")
        .filter(
            pl.col("as_of_value").is_not_null(),
            pl.col("true_value").is_not_null(),
            pl.col("geo_value") != "us",
        )
        .with_columns(abs_revision=(pl.col("true_value") - pl.col("as_of_value")).abs())
        .join(
            pair_scores.select(["nowcaster", "artifact_id", "report_time", "geo_value", "signal", "geo_type"]).unique(),
            on=["report_time", "geo_value", "signal", "geo_type"],
            how="inner",
        )
        .group_by(["nowcaster", "artifact_id", "report_time", "geo_value", "signal", "geo_type"])
        .agg(pl.col("abs_revision").max().alias("max_abs_revision"))
    )
    return revision_max.with_columns(
        rn_revision=pl.col("max_abs_revision").rank("ordinal", descending=True).over(partition_cols)
    ).select([*_PAIR_KEY, "max_abs_revision", "rn_revision"])


def compute_supplemental_ranks(
    pair_scores: pl.DataFrame,
    partition_cols: list[str] = _PARTITION_COLS,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Compute per-pair AE rank and per-origin median rel_WIS rank."""
    ae_ranks = (
        pair_scores.filter(pl.col("mean_ae").is_not_null())
        .with_columns(rn_ae_best=pl.col("mean_ae").rank("ordinal").over(partition_cols))
        .select([*_PAIR_KEY, "rn_ae_best"])
    )
    origin_rwis_ranks = (
        pair_scores.group_by([*partition_cols, "report_time"])
        .agg(pl.col("mean_rwis").median().alias("origin_median_rwis"))
        .with_columns(
            rn_origin_best=pl.col("origin_median_rwis").rank("ordinal").over(partition_cols),
            rn_origin_worst=pl.col("origin_median_rwis").rank("ordinal", descending=True).over(partition_cols),
        )
        .select([*partition_cols, "report_time", "rn_origin_best", "rn_origin_worst"])
    )
    return ae_ranks, origin_rwis_ranks


def select_fan_pairs(
    pair_scores: pl.DataFrame,
    ae_ranks: pl.DataFrame,
    revision_ranks: pl.DataFrame,
    origin_rwis_ranks: pl.DataFrame,
    partition_cols: list[str] = _PARTITION_COLS,
    top_n: int = 2,
) -> pl.DataFrame:
    """Select fan pairs (``_PAIR_KEY``) for the fan chart via multi-criterion ranking."""
    return (
        pair_scores.with_columns(
            rn_rwis_best=pl.col("mean_rwis").rank("ordinal").over(partition_cols),
            rn_rwis_worst=pl.col("mean_rwis").rank("ordinal", descending=True).over(partition_cols),
            rn_wis_best=pl.col("mean_wis").rank("ordinal").over(partition_cols),
        )
        .join(ae_ranks, on=_PAIR_KEY, how="left")
        .join(revision_ranks, on=_PAIR_KEY, how="left")
        .join(origin_rwis_ranks, on=[*partition_cols, "report_time"], how="left")
        .filter(
            (pl.col("rn_rwis_best") <= top_n)
            | (pl.col("rn_rwis_worst") <= top_n)
            | (pl.col("rn_wis_best") <= top_n)
            | (pl.col("rn_ae_best") <= top_n)
            | (pl.col("rn_revision") <= top_n)
            | (pl.col("rn_origin_best") <= top_n)
            | (pl.col("rn_origin_worst") <= top_n)
        )
        .select(["nowcaster", "artifact_id", "report_time", "geo_value", "signal", "geo_type"])
    )


def build_context_dates(
    fan_pairs: pl.DataFrame,
    dow_int: int,
    weeks_back: int = 16,
    weeks_forward: int = 8,
) -> pl.DataFrame:
    """Generate a date grid around each fan pair, with reference_time snapped to the DOW anchor."""
    offset_weeks = pl.Series("offset_weeks", list(range(-weeks_back, weeks_forward + 1)))
    return (
        fan_pairs.join(offset_weeks.to_frame(), how="cross")
        .with_columns(
            reference_time=(pl.col("report_time").cast(pl.Int32) + pl.col("offset_weeks") * 7)
            .pipe(lambda raw: raw - ((raw + 4) % 7 - pl.lit(dow_int) + 7) % 7)
            .cast(pl.Date)
        )
        .drop("offset_weeks")
        .with_columns(model=pl.col("nowcaster") + "/" + pl.col("artifact_id").str.slice(0, 8))
    )


def build_fan_predictions(
    fan_preds: pl.DataFrame,
    versioned_df: pl.DataFrame,
    truth_df: pl.DataFrame,
    pair_mean_rwis: pl.DataFrame,
    revision_ranks: pl.DataFrame,
    by_cols: list[str] = _ASOF_BY_COLS,
) -> pl.DataFrame:
    """Join fan chart predictions with truth, as-of value, mean_rwis, and max_abs_revision."""
    empty_schema = {
        **_PRED_SCHEMA,
        "nowcaster": pl.String,
        "artifact_id": pl.String,
        "model": pl.String,
        "true_value": pl.Float64,
        "as_of_value": pl.Float64,
        "mean_rwis": pl.Float64,
        "max_abs_revision": pl.Float64,
    }
    if fan_preds.is_empty():
        return pl.DataFrame(schema=empty_schema)
    pred_dates = fan_preds.select(["nowcaster", "artifact_id", "model", *by_cols, "report_time"]).unique()
    pred_aoi = asof_join_versioned(pred_dates, versioned_df, by_cols).select(
        ["nowcaster", "artifact_id", "report_time", "reference_time", "geo_type", "geo_value", "as_of_value"]
    )
    revision_for_preds = revision_ranks.select([*_PAIR_KEY, "max_abs_revision"])
    return (
        fan_preds.join(truth_df, on=["signal", "reference_time", "geo_type", "geo_value"], how="left")
        .join(
            pred_aoi,
            on=["nowcaster", "artifact_id", "report_time", "reference_time", "geo_type", "geo_value"],
            how="left",
        )
        .join(
            pair_mean_rwis,
            on=["nowcaster", "artifact_id", "signal", "report_time", "geo_value", "geo_type"],
            how="left",
        )
        .join(revision_for_preds, on=_PAIR_KEY, how="left")
    )


def build_coverage_from_preds(
    all_preds: pl.DataFrame,
    truth_df: pl.DataFrame,
) -> pl.DataFrame:
    """Compute empirical coverage per (model, signal, geo_type, geo_value, quantile_level)."""
    empty_schema = {
        "model": pl.String,
        "signal": pl.String,
        "geo_type": pl.String,
        "geo_value": pl.String,
        "quantile_level": pl.Float64,
        "empirical_coverage": pl.Float64,
        "n_obs": pl.Int64,
    }
    if all_preds.is_empty():
        return pl.DataFrame(schema=empty_schema)
    return (
        all_preds.join(truth_df, on=["signal", "reference_time", "geo_type", "geo_value"], how="inner")
        .with_columns(covered=(pl.col("true_value") <= pl.col("value")).cast(pl.Float64))
        .group_by(["model", "signal", "geo_type", "geo_value", "quantile_level", "horizon"])
        .agg(
            pl.col("covered").mean().alias("empirical_coverage"),
            pl.col("covered").count().alias("n_obs"),
        )
    )


# ---------------------------------------------------------------------------
# DB assembly
# ---------------------------------------------------------------------------


def _read_frame(hook, sql: str, schema: dict, parameters=None) -> pl.DataFrame:
    return hook.get_polars_df(sql, parameters).cast(schema).select(list(schema))


def read_null_scores(
    hook,
    nowcasts_schema: str,
    table: str,
    nowcaster_label: str,
    score_tables: list[str],
    eval_signals: list[str],
    start_date: str,
    end_date: str,
    compared_clause: str = "",
) -> pl.DataFrame | None:
    """Read null scores only for the keys that at least one model scored.

    The null tables hold every geo in the versioned data, but all consumers
    inner-join null rows onto model rows. The semi-join keeps the excess in
    Postgres. *compared_clause* is a ``compared_rows_clause`` for the alias
    ``null_rows``.
    """
    full_table = f"{nowcasts_schema}.{table}"
    if not score_tables or hook.get_first("SELECT to_regclass(%s)", parameters=(full_table,))[0] is None:
        return None

    has_col = (
        hook.get_first(
            "SELECT COUNT(*) FROM information_schema.columns"
            f" WHERE table_schema = '{nowcasts_schema}' AND table_name = %s"
            " AND column_name = 'null_data_available'",
            parameters=(table,),
        )[0]
        > 0
    )
    select_col = "null_data_available" if has_col else "NULL::boolean AS null_data_available"
    model_keys = " UNION ".join(
        f"SELECT signal, report_time, reference_time, geo_type, geo_value"
        f" FROM {nowcasts_schema}.{score_table} WHERE report_time BETWEEN %s AND %s"
        for score_table in score_tables
    )
    return (
        _read_frame(
            hook,
            f"""
            SELECT signal, report_time, reference_time,
                   COALESCE(horizon, (reference_time - report_time) / 7) AS horizon,
                   geo_type, geo_value, null_wis, null_log_wis, {select_col}
            FROM {full_table} AS null_rows
            WHERE report_time BETWEEN %s AND %s
              AND signal = ANY(%s)
              AND (signal, report_time, reference_time, geo_type, geo_value) IN ({model_keys})
              {compared_clause}
            """,
            _NULL_SCORE_SCHEMA,
            parameters=(start_date, end_date, eval_signals, *[start_date, end_date] * len(score_tables)),
        )
        .with_columns(
            nowcaster=pl.lit(nowcaster_label),
            artifact_id=pl.lit("null"),
            wis=pl.col("null_wis"),
            ae_median=pl.col("null_wis"),
            l1_calibration=pl.lit(None, dtype=pl.Float64),
            log_wis=pl.col("null_log_wis"),
        )
        .drop("null_wis", "null_log_wis")
    )


def assemble_evaluation_data(
    hook,
    *,
    nowcasts_schema: str,
    versioned_schema: str,
    versioned_table: str,
    dow_int: int,
    start_date: str,
    end_date: str,
    artifacts: list[tuple[str, str]],
    annotated_configs: list[dict],
    eval_signals: list[str],
    exclude_geos: list[tuple[str, str]] | None,
    versioning_sql: str,
    truth_query: str,
    max_prediction_value: float | None = None,
    fill_method_filter: str = "",
    max_latency_weeks: int | None = None,
    exclusions: list[dict] | None = None,
) -> EvaluationData:
    """Assemble all DataFrames needed to render an evaluation notebook.

    Reads model scores, null scores, versioning stats, raw predictions, and
    versioned reference data from the database, then computes fan pair
    selection and context windows in Python.

    Parameters
    ----------
    hook:
        Object with ``.get_polars_df`` and ``.get_first`` — satisfied
        by both ``PostgresHookDelphi`` and the adapter in render_nowcast_eval.py.
    artifacts:
        ``(nowcaster, artifact_id)`` pairs to load scores and predictions for.
    annotated_configs:
        Per-model config dicts with ``artifact_id`` already resolved; filtered
        down to only those with actual score data before being returned.
    versioning_sql:
        Pre-rendered versioning summary SQL (caller handles Jinja templating).
    truth_query:
        Pre-rendered truth SELECT returning
        ``(signal, reference_time, geo_type, geo_value, true_value)``.
        Only the geo types in the model scores are read.
    fill_method_filter:
        An ``AND fill_method IN (...)`` clause for the versioned context read,
        or an empty string; see ``evaluation_dag.fill_method_filter``.
    max_latency_weeks, exclusions:
        Scores and predictions of stale keys and of the exclusion windows are
        not read; see ``scoring_exclusions``. The stale keys are returned in
        ``stale_keys``.
    """
    if max_latency_weeks is not None:
        check_data_latency(hook, nowcasts_schema, dow_int, start_date, end_date)

    def compared(alias: str) -> str:
        return compared_rows_clause(alias, nowcasts_schema, dow_int, max_latency_weeks, exclusions)

    # --- Model scores --------------------------------------------------------
    frames = []
    score_tables = []
    for nowcaster, artifact_id in artifacts:
        score_table = f"{nowcaster}_{artifact_id}_scores"
        # A registered artifact has no score table if its model produced no predictions.
        if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{score_table}",))[0] is None:
            continue
        score_tables.append(score_table)
        frames.append(
            _read_frame(
                hook,
                f"""
                SELECT signal, report_time, reference_time, horizon,
                       geo_type, geo_value, wis, ae_median, l1_calibration, log_wis
                FROM {nowcasts_schema}.{score_table} AS model_scores
                WHERE report_time BETWEEN %s AND %s
                  {compared("model_scores")}
                """,
                _SCORE_SCHEMA,
                parameters=(start_date, end_date),
            ).with_columns(nowcaster=pl.lit(nowcaster), artifact_id=pl.lit(artifact_id))
        )
    if not frames:
        raise ValueError(
            f"No score table in {nowcasts_schema} for any of {len(artifacts)} artifacts;"
            " run the score task first (set force_score if the run grid is empty)"
        )
    model_scores = pl.concat(frames)
    active_ids = set(model_scores["artifact_id"].unique().to_list())
    annotated_configs = [cfg for cfg in annotated_configs if cfg.get("artifact_id") in active_ids]

    # --- Null scores ---------------------------------------------------------
    zero_null_df = read_null_scores(
        hook,
        nowcasts_schema,
        "null_scores",
        "null",
        score_tables,
        eval_signals,
        start_date,
        end_date,
        compared("null_rows"),
    )
    ff_null_df = read_null_scores(
        hook,
        nowcasts_schema,
        "null_fill_forward_scores",
        "null_fill_forward",
        score_tables,
        eval_signals,
        start_date,
        end_date,
        compared("null_rows"),
    )
    scores = merge_score_frames(model_scores, zero_null_df, ff_null_df)
    stale_keys = (
        _read_frame(
            hook,
            stale_keys_sql(nowcasts_schema, dow_int, max_latency_weeks),
            STALE_KEY_SCHEMA,
            parameters=(start_date, end_date, eval_signals),
        )
        if max_latency_weeks is not None
        else pl.DataFrame(schema=STALE_KEY_SCHEMA)
    )

    # --- Versioning summary --------------------------------------------------
    versioning = _read_frame(hook, versioning_sql, _VERSIONING_SCHEMA)

    # --- Truth ---------------------------------------------------------------
    # Postgres pushes the geo_type filter down into the truth query's scan.
    truth_df = _read_frame(
        hook,
        f"SELECT * FROM ({truth_query}\n) truth WHERE geo_type = ANY(%s)",
        _TRUTH_SCHEMA,
        parameters=(sorted(model_scores["geo_type"].unique().to_list()),),
    )

    # --- Raw predictions -----------------------------------------------------
    null_counts: dict[str, int] = {}
    total_counts: dict[str, int] = {}
    raw_frames = []
    for nowcaster, artifact_id in artifacts:
        pred_table = f"{nowcaster}_{artifact_id}"
        if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{pred_table}",))[0] is None:
            continue
        frame = _read_frame(
            hook,
            f"""
            SELECT signal, report_time, reference_time, horizon,
                   geo_type, geo_value,
                   output_type_id::double precision AS quantile_level,
                   value
            FROM {nowcasts_schema}.{pred_table} AS predictions
            WHERE output_type = 'quantile'
              AND report_time BETWEEN %s AND %s
              {compared("predictions")}
            """,
            _PRED_SCHEMA,
            parameters=(start_date, end_date),
        )
        if not frame.is_empty():
            frame = frame.with_columns(
                nowcaster=pl.lit(nowcaster),
                artifact_id=pl.lit(artifact_id),
                model=pl.lit(f"{nowcaster}/{artifact_id[:8]}"),
            )
            _pred_groups = frame.select(["report_time", "geo_type", "geo_value", "reference_time"]).unique()
            total_counts[artifact_id] = len(_pred_groups)
            null_counts[artifact_id] = (
                frame.filter(pl.col("value").is_null())
                .select(["report_time", "geo_type", "geo_value", "reference_time"])
                .unique()
                .shape[0]
            )
            raw_frames.append(frame)
    all_preds = (
        pl.concat(raw_frames)
        if raw_frames
        else pl.DataFrame(schema={**_PRED_SCHEMA, "nowcaster": pl.String, "artifact_id": pl.String, "model": pl.String})
    )

    # --- Drop out-of-range predictions ---------------------------------------
    # Crossed quantiles are sorted at notebook render time; only drop groups
    # where any quantile exceeds the plausible ceiling set by the pipeline.
    _QUANT_GROUP = ["artifact_id", "report_time", "geo_type", "geo_value", "reference_time"]
    if not all_preds.is_empty() and max_prediction_value is not None:
        out_of_range = (
            all_preds.filter(pl.col("quantile_level").is_not_null())
            .group_by(_QUANT_GROUP)
            .agg(pl.col("value").max().alias("max_val"))
            .filter(pl.col("max_val") > max_prediction_value)
            .select(_QUANT_GROUP)
        )
        if len(out_of_range) > 0:
            oor_counts = out_of_range.group_by("artifact_id").agg(pl.len().alias("n_oor"))
            for row in oor_counts.iter_rows(named=True):
                null_counts[row["artifact_id"]] = null_counts.get(row["artifact_id"], 0) + row["n_oor"]
            all_preds = all_preds.join(out_of_range, on=_QUANT_GROUP, how="anti")

    # --- Exclude geos --------------------------------------------------------
    if exclude_geos:
        excl = [{"geo_type": gt, "geo_value": gv} for gt, gv in exclude_geos]
        scores = scores.filter(~pl.struct("geo_type", "geo_value").is_in(excl))
        versioning = versioning.filter(~pl.struct("geo_type", "geo_value").is_in(excl))
        all_preds = all_preds.filter(~pl.struct("geo_type", "geo_value").is_in(excl))
        stale_keys = stale_keys.filter(~pl.struct("geo_type", "geo_value").is_in(excl))

    # --- Fan pair selection --------------------------------------------------
    model_nowcasters = {nc for nc, _ in artifacts}
    pair_scores = compute_pair_scores(scores, all_preds, model_nowcasters)

    # Bulk versioned pull for revision computation and context window.
    # All consumers use a subset of the (signal, geo_type, geo_value) series in pair_scores.
    versioned_df = pl.DataFrame(schema=_VERSIONED_SCHEMA)
    if not pair_scores.is_empty():
        series = pair_scores.select(["signal", "geo_type", "geo_value"]).unique()
        origin_max = pair_scores["report_time"].max()
        origin_min = pair_scores["report_time"].min()
        versioned_df = _read_frame(
            hook,
            f"""
            SELECT signal,
                   (time_value::date
                    - mod(EXTRACT(DOW FROM time_value::date)::int - %s + 7, 7)
                   )::date                          AS reference_time,
                   geo_type, geo_value, value,
                   report_ts_nominal_start::date    AS rts
            FROM {versioned_schema}.{versioned_table}
            WHERE (signal, geo_type, geo_value) IN (
                      SELECT * FROM unnest(%s::text[], %s::text[], %s::text[])
                  )
              AND is_deleted = FALSE
              {fill_method_filter}
              AND report_ts_nominal_start <= %s
              AND (time_value::date
                   - mod(EXTRACT(DOW FROM time_value::date)::int - %s + 7, 7)
                  ) BETWEEN %s AND %s
            """,
            _VERSIONED_SCHEMA,
            parameters=(
                dow_int,
                series["signal"].to_list(),
                series["geo_type"].to_list(),
                series["geo_value"].to_list(),
                str(origin_max),
                dow_int,
                str(origin_min - timedelta(weeks=28)),
                str(origin_max + timedelta(weeks=10)),
            ),
        )

    revision_ranks = pl.DataFrame(
        schema={
            "nowcaster": pl.String,
            "artifact_id": pl.String,
            "report_time": pl.Date,
            "geo_type": pl.String,
            "geo_value": pl.String,
            "max_abs_revision": pl.Float64,
            "rn_revision": pl.UInt32,
        }
    )
    if not versioned_df.is_empty():
        qualifying_pairs = pair_scores.select(
            ["nowcaster", "artifact_id", "report_time", "geo_value", "signal", "geo_type"]
        ).unique()
        revision_query = (
            scores.filter(pl.col("nowcaster").is_in(list(model_nowcasters)))
            .join(qualifying_pairs, on=["nowcaster", "artifact_id", "report_time", "geo_value", "signal", "geo_type"])
            .select(["report_time", "geo_value", "signal", "geo_type", "reference_time"])
            .unique()
        )
        revision_aoi = asof_join_versioned(revision_query, versioned_df)
        revision_with_rank = compute_revision_ranks(revision_aoi, truth_df, pair_scores)
        if not revision_with_rank.is_empty():
            revision_ranks = revision_with_rank

    ae_ranks, origin_rwis_ranks = compute_supplemental_ranks(pair_scores)
    fan_pairs = select_fan_pairs(pair_scores, ae_ranks, revision_ranks, origin_rwis_ranks)

    # --- Fan predictions -----------------------------------------------------
    fan_preds = all_preds.join(fan_pairs.select(_PAIR_KEY), on=_PAIR_KEY)
    pair_mean_rwis = pair_scores.select(
        ["nowcaster", "artifact_id", "report_time", "geo_value", "signal", "geo_type", "mean_rwis"]
    )
    predictions = build_fan_predictions(fan_preds, versioned_df, truth_df, pair_mean_rwis, revision_ranks)

    # --- Context window ------------------------------------------------------
    context_dates = build_context_dates(fan_pairs, dow_int)
    context_data = pl.DataFrame(
        schema={
            "model": pl.String,
            "report_time": pl.Date,
            "geo_type": pl.String,
            "geo_value": pl.String,
            "signal": pl.String,
            "reference_time": pl.Date,
            "true_value": pl.Float64,
            "as_of_value": pl.Float64,
        }
    )
    if not context_dates.is_empty():
        context_aoi = asof_join_versioned(context_dates, versioned_df)
        context_data = (
            context_aoi.join(truth_df, on=["signal", "reference_time", "geo_type", "geo_value"], how="left")
            .filter(pl.col("as_of_value").is_not_null() | pl.col("true_value").is_not_null())
            .select(
                [
                    "model",
                    "report_time",
                    "geo_type",
                    "geo_value",
                    "signal",
                    "reference_time",
                    "true_value",
                    "as_of_value",
                ]
            )
        )

    # --- Coverage ------------------------------------------------------------
    coverage = build_coverage_from_preds(all_preds, truth_df)

    annotated_configs = [
        {
            **cfg,
            "dropped": null_counts.get(cfg.get("artifact_id"), 0),
            "dropped %": round(
                100 * null_counts.get(cfg.get("artifact_id"), 0) / total
                if (total := total_counts.get(cfg.get("artifact_id"), 0)) > 0
                else 0.0,
                1,
            ),
        }
        for cfg in annotated_configs
    ]

    return EvaluationData(
        scores=scores,
        versioning=versioning,
        predictions=predictions,
        context_data=context_data,
        coverage=coverage,
        annotated_configs=annotated_configs,
        stale_keys=stale_keys,
    )
