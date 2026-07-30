---
title: Nowcast Evaluation
marimo-version: "0.23.9"
width: "full"
---

```{.marimo hide_code="true"}
import json
import os

import altair as alt
import marimo as mo
import polars as pl
```

```{.marimo hide_code="true"}
PIPELINE_ID = os.getenv("NOWCAST_PIPELINE_ID", "nhsn")
GEO_TYPE = os.getenv("NOWCAST_GEO_TYPE", "state")
VERSIONING_PATH = os.getenv("NOWCAST_VERSIONING_PARQUET")
EVAL_CONFIGS = json.loads(os.getenv("NOWCAST_EVAL_CONFIGS", "[]"))
GENERATED_AT = os.getenv("NOWCAST_GENERATED_AT", "")
_EXCLUDE_GEOS = [tuple(pair) for pair in json.loads(os.getenv("NOWCAST_EXCLUDE_GEOS", "[]"))]

_raw_scores = pl.read_parquet(os.getenv("NOWCAST_SCORES_PARQUET", "_local/nhsn_nowcast_scores.parquet"))
_backfill = {c: pl.lit(None, dtype=pl.Float64) for c in ("log_wis", "rel_log_wis") if c not in _raw_scores.columns}
NULL_NOWCASTERS = {"null", "null_fill_forward"}
_excl_structs = [{"geo_type": gt, "geo_value": gv} for gt, gv in _EXCLUDE_GEOS]
scores = (
    _raw_scores
    .with_columns(
        model=pl.when(pl.col("nowcaster").is_in(list(NULL_NOWCASTERS)))
        .then(pl.col("nowcaster"))
        .otherwise(pl.col("nowcaster") + "/" + pl.col("artifact_id").str.slice(0, 8)),
        **_backfill,
    )
    .pipe(lambda df: df.filter(~pl.struct("geo_type", "geo_value").is_in(_excl_structs)) if _excl_structs else df)
)
targets = scores["target"].unique().sort().to_list()
models = scores.filter(~pl.col("nowcaster").is_in(list(NULL_NOWCASTERS)))["model"].unique().sort().to_list()
_predictions_path = os.getenv("NOWCAST_PREDICTIONS_PARQUET")
predictions = (
    pl.read_parquet(_predictions_path)
    if _predictions_path and os.path.exists(_predictions_path)
    else pl.DataFrame()
)
_context_path = os.getenv("NOWCAST_CONTEXT_PARQUET")
context_data = (
    pl.read_parquet(_context_path)
    if _context_path and os.path.exists(_context_path)
    else pl.DataFrame()
)
_coverage_path = os.getenv("NOWCAST_COVERAGE_PARQUET")
coverage_data = (
    pl.read_parquet(_coverage_path)
    if _coverage_path and os.path.exists(_coverage_path)
    else pl.DataFrame()
)
```

```{.marimo hide_code="true"}
_COMMENTARY = {
    "nhsn": (
        "NHSN hospital admissions undergo weekly revisions as facilities submit corrections. "
        "`rel_wis` < 1 means the model beats the as-of snapshot null baseline. "
        "Negative horizons are nowcasts (predicting a week not yet fully reported)."
    ),
}

VERSIONING_NOTES = os.getenv("NOWCAST_VERSIONING_NOTES")
CROSS_MODEL_NOTES = os.getenv("NOWCAST_CROSS_MODEL_NOTES")
PER_MODEL_NOTES = os.getenv("NOWCAST_PER_MODEL_NOTES")

mo.md(f"""
# Nowcast evaluation — {PIPELINE_ID.upper()} ({GEO_TYPE}) · {", ".join(targets)}

Origin dates **{scores["origin_date"].min()}** – **{scores["origin_date"].max()}**,
{len(models)} model configuration(s), {scores["geo_value"].n_unique()} geo value(s).

{_COMMENTARY.get(PIPELINE_ID, "")}

*Generated on {GENERATED_AT}*
""")
```

## Source versioning

```{.marimo hide_code="true"}
if VERSIONING_PATH and os.path.exists(VERSIONING_PATH):
    rev = pl.read_parquet(VERSIONING_PATH)

    nation_rev = rev.filter(pl.col("geo_type") == "nation")
    geo_rev = rev.filter(pl.col("geo_type") == GEO_TYPE)

    _spread_base = alt.Chart(nation_rev).encode(
        x=alt.X("reference_date:T", title="Reference date", axis=alt.Axis(format="%Y-%m-%d", labelAngle=-45)),
        y=alt.Y("rel_spread:Q", title="Relative spread", axis=alt.Axis(format="%")),
    )
    spread_over_time = (
        alt.layer(_spread_base.mark_line(), _spread_base.mark_point(size=30))
        .properties(title="National relative spread over time (max−min)/max", width=700, height=200)
    )

    _max_revisions = int(geo_rev["n_revisions"].quantile(0.99))
    rev_hist = (
        alt.Chart(geo_rev.filter(pl.col("n_revisions") <= _max_revisions).select("n_revisions"))
        .mark_bar()
        .encode(
            x=alt.X("n_revisions:Q", bin=alt.Bin(maxbins=20), title="Revisions", axis=alt.Axis(tickBand="center")),
            y=alt.Y("count()", title="Count"),
        )
        .properties(title=f"{GEO_TYPE} revision count distribution (≤99th pct)", width=280, height=180)
    )

    _max_weeks = int(geo_rev["weeks_to_final"].quantile(0.99))
    weeks_hist = (
        alt.Chart(geo_rev.filter(pl.col("weeks_to_final") <= _max_weeks).select("weeks_to_final"))
        .mark_bar()
        .encode(
            x=alt.X("weeks_to_final:Q", bin=alt.Bin(step=1), title="Weeks to final", axis=alt.Axis(tickBand="center")),
            y=alt.Y("count()", title="Count"),
        )
        .properties(title=f"{GEO_TYPE} weeks-to-final distribution (≤99th pct)", width=280, height=180)
    )

    top_latency = (
        geo_rev.filter(pl.col("n_revisions") > 1)
        .group_by("geo_value")
        .agg(pl.col("rel_spread").mean().alias("mean_rel_spread"))
        .sort("mean_rel_spread", descending=True)
        .head(20)
    )
    latency_bar = (
        alt.Chart(top_latency)
        .mark_bar()
        .encode(
            x=alt.X("mean_rel_spread:Q", title="Mean relative spread", axis=alt.Axis(format="%")),
            y=alt.Y("geo_value:N", sort="-x", title=None),
        )
        .properties(title=f"20 most-revised {GEO_TYPE} geos (mean spread)", width=350, height=400)
    )

    _versioning_out = mo.vstack([
        mo.as_html(spread_over_time),
        mo.hstack([mo.as_html(rev_hist), mo.as_html(weeks_hist), mo.as_html(latency_bar)]),
    ])
else:
    _versioning_out = mo.callout(
        mo.md("Versioning data not available — set `NOWCAST_VERSIONING_PARQUET` to enable this section."),
        kind="warn",
    )
mo.vstack([_versioning_out, mo.callout(mo.md(VERSIONING_NOTES), kind="info")] if VERSIONING_NOTES else [_versioning_out])
```

## Cross-model comparison

```{.marimo hide_code="true"}
_fit_dates = (
    scores.filter(~pl.col("nowcaster").is_in(list(NULL_NOWCASTERS)))
    .group_by("artifact_id")
    .agg(
        pl.col("origin_date").min().alias("fit_start"),
        pl.col("origin_date").max().alias("fit_end"),
    )
)

_config_rows = [
    {"model": cfg["model"], "signal": cfg["signal"], "artifact_id": cfg.get("artifact_id"), **cfg.get("params", {})}
    for cfg in EVAL_CONFIGS
    if cfg.get("model") != "null"
]

_configs_df = None
if _config_rows:
    _base = pl.DataFrame(_config_rows)
    _configs_df = (
        _base.join(_fit_dates, on="artifact_id", how="left")
        if "artifact_id" in _base.columns
        else _base
    )


def _sticky_table_html(df: pl.DataFrame) -> mo.Html:
    _th = "padding:4px 8px;border:1px solid #ccc;white-space:nowrap;background:#f5f5f5;"
    _td = "padding:4px 8px;border:1px solid #ccc;white-space:nowrap;"
    header = "".join(f'<th style="{_th}">{c}</th>' for c in df.columns)
    rows = "".join(
        "<tr>" + "".join(f'<td style="{_td}">{v}</td>' for v in row) + "</tr>"
        for row in df.rows()
    )
    return mo.Html(
        '<div style="position:sticky;top:0;z-index:100;background:white;'
        'box-shadow:0 2px 6px rgba(0,0,0,0.12);padding:6px 8px;margin-bottom:8px;">'
        '<details open><summary style="font-weight:bold;cursor:pointer;">Model configurations</summary>'
        '<div style="max-height:220px;overflow-y:auto;margin-top:4px;">'
        '<table style="border-collapse:collapse;font-size:12px;width:max-content;">'
        f"<thead><tr>{header}</tr></thead><tbody>{rows}</tbody>"
        "</table></div></details></div>"
    )


mo.vstack([
    *([_sticky_table_html(_configs_df)] if _configs_df is not None else []),
])
```

```{.marimo hide_code="true"}
_model_config_lookup = pl.DataFrame(
    [
        {
            "model": f"{cfg['model']}/{cfg['artifact_id'][:8]}",
            "config": ", ".join(f"{k}={v}" for k, v in cfg.get("params", {}).items()),
        }
        for cfg in EVAL_CONFIGS
        if cfg.get("model") != "null" and cfg.get("artifact_id")
    ],
    schema={"model": pl.String, "config": pl.String},
)

# (metric, ylabel, log_scale, baseline_y, color_scale)
_CROSS_METRICS = [
    ("rel_wis",        "Rel WIS",        True,  1.0,  alt.Scale(scheme="redblue", domainMid=1, reverse=True)),
    ("wis",            "WIS",            True,  None, alt.Scale(scheme="viridis", reverse=True)),
    ("ae_median",      "AE (50% forecast)",    True,  None, alt.Scale(scheme="viridis", reverse=True)),
    ("l1_calibration", "L1 calibration", False, 0.0,  alt.Scale(scheme="viridis", reverse=True)),
    # ("rel_log_wis",    "Rel log-WIS",    True,  1.0,  alt.Scale(scheme="redblue", domainMid=1, reverse=True)),
    # ("log_wis",        "Log-WIS",        True,  None, alt.Scale(scheme="viridis", reverse=True)),
]


_REL_METRICS = {"rel_wis": ("wis", "rel_wis"), "rel_log_wis": ("log_wis", "rel_log_wis")}

if "null_data_available" in scores.columns:
    _bad_nda = (
        scores
        .filter(
            pl.col("nowcaster") == "null",
            pl.col("null_data_available") == False,
            pl.col("horizon") != 0,
            pl.col("wis").is_not_null(),
        )
    )
    assert _bad_nda.is_empty(), (
        f"null_data_available=False at non-zero horizon — scoring SQL bug? "
        f"({len(_bad_nda)} rows, horizons: {sorted(_bad_nda['horizon'].unique().to_list())})"
    )

_JOIN_COLS = ["target", "origin_date", "target_end_date", "geo_type", "geo_value"]
_null_base = scores.filter(pl.col("nowcaster") == "null", pl.col("geo_type") == GEO_TYPE)
_null_lookup = {
    base_col: (
        _null_base
        .select([*_JOIN_COLS, pl.col(base_col).alias("_null_wis")])
        .drop_nulls("_null_wis")
    )
    for base_col in {base for base, _ in _REL_METRICS.values()}
}


def _cross_lag_chart(metric, ylabel, log_scale, baseline_y, stat="mean"):
    pre_filter = [pl.col("horizon").is_not_null(), pl.col("geo_type") == GEO_TYPE]
    if metric in _REL_METRICS:
        base_col, rel_col = _REL_METRICS[metric]
        model_scores = (
            scores
            .filter(
                *pre_filter,
                ~pl.col("nowcaster").is_in(list(NULL_NOWCASTERS)),
                pl.col(base_col).is_not_null(),
            )
            .join(_null_lookup[base_col], on=_JOIN_COLS, how="inner")
        )
        if stat == "median":
            data = (
                model_scores
                .filter(pl.col("_null_wis") > 0)
                .with_columns((pl.col(base_col) / pl.col("_null_wis")).alias("_ratio"))
                .group_by("model", "target", "horizon")
                .agg(pl.col("_ratio").median().alias("val"))
                .with_columns(lag=-pl.col("horizon"))
                .sort("lag")
                .join(_model_config_lookup, on="model", how="left")
            )
        else:
            data = (
                model_scores
                .group_by("model", "target", "horizon")
                .agg(
                    pl.col(base_col).sum().alias("_sum_model"),
                    pl.col("_null_wis").sum().alias("_sum_null"),
                )
                .with_columns(val=pl.col("_sum_model") / pl.col("_sum_null"))
                .drop("_sum_model", "_sum_null")
                .with_columns(lag=-pl.col("horizon"))
                .sort("lag")
                .join(_model_config_lookup, on="model", how="left")
            )
    else:
        agg_fn = pl.col(metric).mean() if stat == "mean" else pl.col(metric).median()
        pre_filter += [pl.col(metric).is_not_null()]
        data = (
            scores
            .filter(*pre_filter)
            .group_by("model", "target", "horizon")
            .agg(agg_fn.alias("val"))
            .with_columns(lag=-pl.col("horizon"))
            .sort("lag")
            .join(_model_config_lookup, on="model", how="left")
        )
    y_enc = alt.Y("val:Q", title=ylabel, scale=alt.Scale(type="log", nice=False) if log_scale else alt.Undefined)
    x_enc = alt.X("lag:Q", title="Lag (weeks)")
    _tooltip = [
        alt.Tooltip("model:N", title="Model"),
        alt.Tooltip("lag:Q", title="Lag"),
        alt.Tooltip("val:Q", format=".3f", title=ylabel),
        alt.Tooltip("config:N", title="Config"),
    ]
    _rule = (
        alt.Chart({"values": [{"y": baseline_y}]})
        .mark_rule(strokeDash=[4, 4], color="gray")
        .encode(y="y:Q")
        if baseline_y is not None else None
    )
    title = f"{ylabel} by lag ({stat})"
    if len(targets) > 1:
        line = alt.Chart().mark_line(point=True).encode(x=x_enc, y=y_enc, color=alt.Color("model:N"), tooltip=_tooltip)
        layers = [line] + ([_rule] if _rule else [])
        return (
            alt.layer(*layers, data=data)
            .facet(facet=alt.Facet("target:N"), columns=2)
            .properties(title=title)
        )
    else:
        line = alt.Chart(data).mark_line(point=True).encode(x=x_enc, y=y_enc, color=alt.Color("model:N"), tooltip=_tooltip)
        layers = [line] + ([_rule] if _rule else [])
        return alt.layer(*layers).properties(title=title, width=500, height=220)


def _cross_geo_heatmap(metric, ylabel, color_scale):
    if metric in _REL_METRICS:
        base_col, rel_col = _REL_METRICS[metric]
        data = (
            scores
            .filter(pl.col("geo_type") == GEO_TYPE, pl.col(rel_col).is_not_null(), pl.col(rel_col) > 0, pl.col(base_col) > 0)
            .group_by("model", "geo_value")
            .agg(
                pl.col(base_col).sum().alias("_sum_model"),
                (pl.col(base_col) / pl.col(rel_col)).sum().alias("_sum_null"),
                pl.col(rel_col).std().alias("std_val"),
            )
            .with_columns(mean_val=(pl.col("_sum_model") / pl.col("_sum_null")))
            .drop("_sum_model", "_sum_null")
            .sort("geo_value")
            .join(_model_config_lookup, on="model", how="left")
        )
    else:
        data = (
            scores
            .filter(pl.col("geo_type") == GEO_TYPE, pl.col(metric).is_not_null())
            .group_by("model", "geo_value")
            .agg(
                pl.col(metric).mean().alias("mean_val"),
                pl.col(metric).std().alias("std_val"),
            )
            .sort("geo_value")
            .join(_model_config_lookup, on="model", how="left")
        )
    return (
        alt.Chart(data)
        .mark_rect()
        .encode(
            x=alt.X("geo_value:N", title="Geo"),
            y=alt.Y("model:N", title=None),
            color=alt.Color("mean_val:Q", title=f"Mean {ylabel}", scale=color_scale),
            tooltip=[
                "geo_value",
                "model",
                alt.Tooltip("mean_val:Q", format=".3f", title=f"Mean {ylabel}"),
                alt.Tooltip("std_val:Q", format=".3f", title=f"SD {ylabel}"),
                alt.Tooltip("config:N", title="Config"),
            ],
        )
        .properties(title=f"Mean {ylabel} by {GEO_TYPE}", width=700, height=max(100, 35 * len(models)))
    )


def _joint_over_time_chart(metric, ylabel, log_scale, baseline_y):
    data = (
        scores
        .filter(
            pl.col("geo_type") == GEO_TYPE,
            pl.col(metric).is_not_null(),
        )
        .group_by("model", "origin_date", "target")
        .agg(pl.col(metric).mean().alias("mean_val"))
        .sort("origin_date")
        .join(_model_config_lookup, on="model", how="left")
    )
    y_enc = alt.Y("mean_val:Q", title=f"Mean {ylabel}", scale=alt.Scale(type="log", nice=False) if log_scale else alt.Undefined)
    _tooltip = [
        alt.Tooltip("model:N", title="Model"),
        alt.Tooltip("origin_date:T", title="Origin date"),
        alt.Tooltip("mean_val:Q", format=".3f", title=ylabel),
        alt.Tooltip("config:N", title="Config"),
    ]
    _rule = (
        alt.Chart({"values": [{"y": baseline_y}]})
        .mark_rule(strokeDash=[4, 4], color="gray")
        .encode(y="y:Q")
        if baseline_y is not None else None
    )
    if len(targets) > 1:
        line = (
            alt.Chart()
            .mark_line(point=True)
            .encode(x=alt.X("origin_date:T", title="Origin date"), y=y_enc, color=alt.Color("model:N"), tooltip=_tooltip)
        )
        layers = [line] + ([_rule] if _rule else [])
        return (
            alt.layer(*layers, data=data)
            .facet(facet=alt.Facet("target:N"), columns=2)
            .properties(title=f"{ylabel} over time ({GEO_TYPE})")
        )
    else:
        line = (
            alt.Chart(data)
            .mark_line(point=True)
            .encode(x=alt.X("origin_date:T", title="Origin date"), y=y_enc, color=alt.Color("model:N"), tooltip=_tooltip)
        )
        layers = [line] + ([_rule] if _rule else [])
        return alt.layer(*layers).properties(title=f"{ylabel} over time ({GEO_TYPE})", width=700, height=250)


if not coverage_data.is_empty():
    _global_coverage = (
        coverage_data
        .join(_model_config_lookup, on="model", how="left")
        .group_by(["model", "target", "quantile_level", "config"])
        .agg(
            (pl.col("empirical_coverage") * pl.col("n_obs")).sum().alias("_w"),
            pl.col("n_obs").sum().alias("total_obs"),
        )
        .with_columns(global_coverage=pl.col("_w") / pl.col("total_obs"))
        .drop("_w")
        .sort("quantile_level")
    )
    _ace_by_geo = (
        coverage_data
        .join(_model_config_lookup, on="model", how="left")
        .with_columns(abs_err=(pl.col("empirical_coverage") - pl.col("quantile_level")).abs())
        .group_by(["model", "target", "geo_type", "geo_value", "config"])
        .agg(pl.col("abs_err").mean().alias("ace"))
    )
    _diag = (
        alt.Chart({"values": [{"x": 0.0, "y": 0.0}, {"x": 1.0, "y": 1.0}]})
        .mark_line(strokeDash=[4, 4], color="gray", strokeWidth=1)
        .encode(x=alt.X("x:Q"), y=alt.Y("y:Q"))
    )
    _rel_line = (
        alt.Chart()
        .mark_line(point=True)
        .encode(
            x=alt.X("quantile_level:Q", title="Nominal quantile", scale=alt.Scale(domain=[0, 1])),
            y=alt.Y("global_coverage:Q", title="Empirical coverage", scale=alt.Scale(domain=[0, 1])),
            color=alt.Color("model:N"),
            tooltip=[
                alt.Tooltip("model:N", title="Model"),
                alt.Tooltip("quantile_level:Q", format=".2f", title="Nominal"),
                alt.Tooltip("global_coverage:Q", format=".3f", title="Empirical"),
                alt.Tooltip("total_obs:Q", format=",d", title="Obs"),
                alt.Tooltip("config:N", title="Config"),
            ],
        )
    )
    _reliability_chart = (
        alt.layer(_diag, _rel_line, data=_global_coverage)
        .facet(facet=alt.Facet("target:N"), columns=2)
        .properties(title="Reliability diagram")
        if len(targets) > 1
        else alt.layer(_diag, _rel_line, data=_global_coverage).properties(
            title="Reliability diagram", width=350, height=300,
        )
    )
    _ace_heatmap = (
        alt.Chart(_ace_by_geo.filter(pl.col("geo_type") == GEO_TYPE))
        .mark_rect()
        .encode(
            x=alt.X("geo_value:N", title="Geo"),
            y=alt.Y("model:N", title=None),
            color=alt.Color("ace:Q", title="ACE", scale=alt.Scale(scheme="orangered")),
            tooltip=[
                "geo_value",
                "model",
                alt.Tooltip("ace:Q", format=".3f", title="ACE"),
                alt.Tooltip("config:N", title="Config"),
            ],
        )
        .properties(title=f"ACE by {GEO_TYPE}", width=700, height=max(100, 35 * len(models)))
    )
    _calibration_block = mo.vstack([
        mo.md("## Calibration (ACE)"),
        mo.hstack([mo.as_html(_reliability_chart), mo.as_html(_ace_heatmap)]),
    ])
else:
    _calibration_block = None

_metric_blocks = []
for metric, ylabel, log_scale, baseline_y, color_scale in _CROSS_METRICS:
    _metric_blocks.append(mo.vstack([
        mo.md(f"## {ylabel}"),
        mo.hstack([
            mo.vstack([
                mo.as_html(_cross_lag_chart(metric, ylabel, log_scale, baseline_y, stat="mean")),
                mo.as_html(_cross_lag_chart(metric, ylabel, log_scale, baseline_y, stat="median")),
            ]),
            mo.as_html(_cross_geo_heatmap(metric, ylabel, color_scale)),
        ]),
    ]))
    if metric == "l1_calibration" and _calibration_block is not None:
        _metric_blocks.append(_calibration_block)

mo.vstack([
    *_metric_blocks,
    *[
        mo.vstack([
            mo.md(f"## {ylabel}"),
            mo.as_html(_joint_over_time_chart(metric, ylabel, log_scale, baseline_y)),
        ])
        for metric, ylabel, log_scale, baseline_y in [
            ("wis", "WIS over time", True, None),
            ("ae_median", "AE over time", True, None),
        ]
    ],
])
```


```{.marimo hide_code="true"}
mo.callout(mo.md(CROSS_MODEL_NOTES), kind="info") if CROSS_MODEL_NOTES else None
```

## Fan Plots

```{.marimo hide_code="true"}
def _fan_chart(preds: pl.DataFrame, context_series: pl.DataFrame, title: str) -> mo.Html:
    if preds.is_empty():
        return mo.callout(mo.md("No prediction data available."), kind="warn")

    target_val = preds["target"].unique().sort()[0]
    plot_df = preds.filter(pl.col("target") == target_val)

    mean_rwis = (
        plot_df
        .filter(pl.col("rel_wis").is_not_null())
        .group_by(["origin_date", "geo_value"])
        .agg(pl.col("rel_wis").mean().alias("mean_rwis"))
    )
    plot_df = (
        plot_df
        .join(mean_rwis, on=["origin_date", "geo_value"], how="left")
        .with_columns(
            facet_label=(
                "geo=" + pl.col("geo_value") + " | origin="
                + pl.col("origin_date").cast(pl.String)
                + " | rWIS=" + pl.col("mean_rwis").round(3).cast(pl.String)
            )
        )
    )

    wide = (
        plot_df
        .with_columns(
            q_col=(
                pl.lit("q")
                + (pl.col("quantile_level") * 100).round(0).cast(pl.Int32).cast(pl.String).str.pad_start(2, "0")
            )
        )
        .pivot(
            on="q_col",
            index=["facet_label", "geo_value", "target_end_date", "true_value", "as_of_value"],
            values="value",
            aggregate_function="first",
        )
    )

    # Merge context rows into wide as null-quantile rows so Vega-Lite's facet
    # filter applies — a bare alt.Chart(separate_df) inside a facet does NOT get
    # facet-filtered, so every panel would see the full series.
    _q_cols = [c for c in wide.columns if c.startswith("q") and c[1:].isdigit()]
    if not context_series.is_empty():
        geo_origin_facet_map = plot_df.select(["geo_value", "origin_date", "facet_label"]).unique()
        _existing_dates = wide.select(["facet_label", "geo_value", "target_end_date"])
        context_rows = (
            context_series
            .filter(pl.col("target") == target_val)
            .join(geo_origin_facet_map, on=["geo_value", "origin_date"], how="inner")
            .select(["facet_label", "geo_value", "target_end_date", "true_value", "as_of_value"])
            .unique(subset=["facet_label", "geo_value", "target_end_date"])
            .join(_existing_dates, on=["facet_label", "geo_value", "target_end_date"], how="anti")
            .with_columns([pl.lit(None, dtype=wide.schema[c]).alias(c) for c in _q_cols])
            .select(wide.columns)
        )
        wide_extended = pl.concat([wide, context_rows], how="vertical")
    else:
        wide_extended = wide

    x_enc = alt.X(
        "target_end_date:T",
        title="Target date",
        axis=alt.Axis(format="%m-%d", labelAngle=-45),
    )

    _pred_filter = "isValid(datum.q50)"
    if wide["target_end_date"].n_unique() == 1:
        band_layers = [
            alt.Chart().transform_filter(_pred_filter).mark_rule(strokeWidth=1, color="steelblue").encode(x=x_enc, y="q05:Q", y2="q95:Q"),
            alt.Chart().transform_filter(_pred_filter).mark_rule(strokeWidth=3, color="steelblue").encode(x=x_enc, y="q10:Q", y2="q90:Q"),
            alt.Chart().transform_filter(_pred_filter).mark_rule(strokeWidth=6, color="steelblue").encode(x=x_enc, y="q20:Q", y2="q80:Q"),
            alt.Chart().transform_filter(_pred_filter).mark_tick(color="steelblue", size=20).encode(x=x_enc, y=alt.Y("q50:Q", title="Value")),
        ]
    else:
        band_layers = [
            alt.Chart().transform_filter(_pred_filter).mark_area(opacity=0.15, color="steelblue").encode(x=x_enc, y="q05:Q", y2="q95:Q"),
            alt.Chart().transform_filter(_pred_filter).mark_area(opacity=0.25, color="steelblue").encode(x=x_enc, y="q10:Q", y2="q90:Q"),
            alt.Chart().transform_filter(_pred_filter).mark_area(opacity=0.40, color="steelblue").encode(x=x_enc, y="q20:Q", y2="q80:Q"),
            alt.Chart().transform_filter(_pred_filter).mark_line(color="steelblue", strokeWidth=2).encode(
                x=x_enc, y=alt.Y("q50:Q", title="Value")
            ),
        ]

    _obs_color = alt.Color(
        "obs_series:N",
        scale=alt.Scale(domain=["Final value", "As_of value"], range=["firebrick", "darkorange"]),
        legend=alt.Legend(title="Observed"),
    )
    _obs_shape = alt.Shape(
        "obs_series:N",
        scale=alt.Scale(domain=["Final value", "As_of value"], range=["diamond", "triangle-up"]),
        legend=alt.Legend(title="Observed"),
    )
    chart = alt.layer(
        *band_layers,
        alt.Chart().transform_filter("isValid(datum.true_value)").transform_calculate(
            obs_series="'Final value'"
        ).mark_line(
            point=alt.OverlayMarkDef(size=60, filled=True),
        ).encode(x=x_enc, y=alt.Y("true_value:Q", title="Value"), color=_obs_color, shape=_obs_shape),
        alt.Chart().transform_filter("isValid(datum.as_of_value)").transform_calculate(
            obs_series="'As_of value'"
        ).mark_line(
            point=alt.OverlayMarkDef(size=60, filled=True),
            strokeDash=[4, 2],
        ).encode(x=x_enc, y=alt.Y("as_of_value:Q", title="Value"), color=_obs_color, shape=_obs_shape),
        data=wide_extended,
    ).facet(
        facet=alt.Facet("facet_label:N", title=None),
        columns=3,
    ).resolve_scale(y="independent", x="independent").properties(title=title)

    return mo.as_html(chart)


_nda_filter = (
    pl.col("null_data_available").is_null() | pl.col("null_data_available")
    if "null_data_available" in scores.columns
    else pl.lit(True)
)
_null_wis_for_scores = (
    scores.filter(pl.col("nowcaster") == "null", pl.col("wis") > 0, _nda_filter)
    .select(["target", "origin_date", "target_end_date", "geo_type", "geo_value", pl.col("wis").alias("null_wis")])
    .unique(subset=["target", "origin_date", "target_end_date", "geo_type", "geo_value"])
)


def _model_fan_section(model_name: str):
    model_preds = predictions.filter(pl.col("model") == model_name, pl.col("geo_type") == GEO_TYPE)
    if model_preds.is_empty():
        return None
    model_context = (
        context_data.filter(pl.col("model") == model_name, pl.col("geo_type") == GEO_TYPE)
        if not context_data.is_empty()
        else pl.DataFrame(schema={"origin_date": pl.Date, "geo_type": pl.String, "geo_value": pl.String, "target": pl.String, "target_end_date": pl.Date, "true_value": pl.Float64, "as_of_value": pl.Float64})
    )

    available_pairs = model_preds.select(["origin_date", "geo_value"]).unique()
    revision_by_pair = (
        model_preds.select(["origin_date", "geo_value", "max_abs_revision"])
        .unique(subset=["origin_date", "geo_value"])
        if "max_abs_revision" in model_preds.columns
        else pl.DataFrame(schema={"origin_date": pl.Date, "geo_value": pl.String, "max_abs_revision": pl.Float64})
    )
    # Rank over ALL scored data (not just available_pairs) so selection isn't
    # constrained by what the DAG happened to pre-load into predictions.
    _per_geo_rank = (
        scores
        .filter(pl.col("model") == model_name, pl.col("geo_type") == GEO_TYPE, pl.col("wis") > 0)
        .join(_null_wis_for_scores, on=["target", "origin_date", "target_end_date", "geo_type", "geo_value"], how="left")
        .filter(pl.col("null_wis").is_not_null(), pl.col("null_wis") > 0)
        .group_by(["origin_date", "geo_value"])
        .agg(
            pl.col("wis").mean().alias("mean_wis"),
            pl.col("null_wis").mean().alias("_mean_null_wis"),
            pl.col("ae_median").mean().alias("mean_ae"),
        )
        .with_columns(geo_rwis=pl.col("mean_wis") / pl.col("_mean_null_wis"))
        .drop("_mean_null_wis")
    )
    pair_rank = (
        _per_geo_rank
        .group_by("origin_date")
        .agg(
            pl.col("geo_rwis").median().alias("mean_rwis"),
            pl.col("mean_wis").median().alias("mean_wis"),
            pl.col("mean_ae").median().alias("mean_ae"),
        )
        .join(
            revision_by_pair
            .group_by("origin_date")
            .agg(pl.col("max_abs_revision").max().alias("max_abs_revision")),
            on="origin_date",
            how="left",
        )
    )

    def _pairs(col: str, descending: bool = False, nn: int = 2, min_gap_days: int = 28) -> pl.DataFrame:
        ranked_origins = (
            pair_rank
            .filter(pl.col(col).is_not_null())
            .sort(col, descending=descending)
            .with_row_index("_origin_rank")
            .select(["origin_date", pl.col(col).alias("_origin_val"), "_origin_rank"])
        )
        _col_map = {"mean_rwis": "geo_rwis", "mean_wis": "mean_wis", "mean_ae": "mean_ae"}
        if col == "max_abs_revision":
            per_geo_src = revision_by_pair.select(["origin_date", "geo_value", pl.col("max_abs_revision").alias("_geo_val")])
        else:
            per_geo_src = _per_geo_rank.select(["origin_date", "geo_value", pl.col(_col_map[col]).alias("_geo_val")])
        # Join all origins to available geos, then take top-nn origins that have
        # at least one available prediction, skipping origins with none.
        candidates = (
            per_geo_src
            .join(ranked_origins, on="origin_date")
            .join(available_pairs, on=["origin_date", "geo_value"])
            .with_columns(_dist=(pl.col("_geo_val") - pl.col("_origin_val")).abs())
            .sort(["_origin_rank", "_dist"])
            .unique(subset=["origin_date"], keep="first")
            .sort("_origin_rank")
            .select(["origin_date", "geo_value"])
        )
        selected_rows = []
        selected_dates = []
        for row in candidates.iter_rows(named=True):
            dt = row["origin_date"]
            if all(abs((dt - sd).days) >= min_gap_days for sd in selected_dates):
                selected_rows.append(row)
                selected_dates.append(dt)
                if len(selected_rows) >= nn:
                    break
        return pl.DataFrame(selected_rows, schema=candidates.schema) if selected_rows else candidates.head(0)

    def _chart(pairs: pl.DataFrame, label: str) -> mo.Html:
        return _fan_chart(
            model_preds.join(pairs, on=["origin_date", "geo_value"]),
            model_context.join(pairs, on=["origin_date", "geo_value"]),
            f"{model_name} — {label}",
        )

    def _labeled_chart(col: str, label: str, descending: bool = False) -> mo.Html:
        return mo.vstack([mo.md(f"**{label}**"), _chart(_pairs(col, descending=descending), label)])

    return mo.vstack([
        mo.md(f"## {model_name}"),
        mo.hstack([
            _labeled_chart("mean_rwis", "Best 2 by rel_WIS (beat null the most)"),
            _labeled_chart("max_abs_revision", "Most revised: largest absolute change between as_of and final value", descending=True),
        ]),
        mo.hstack([
            _labeled_chart("mean_wis",  "Best 2 by WIS (lowest absolute error)"),
            _labeled_chart("mean_ae",   "Best 2 by AE (lowest median absolute error)"),
        ]),
        mo.hstack([
            _labeled_chart("mean_rwis", "Worst 2 by rel_WIS (underperformed null the most)", descending=True),
        ]),
    ])


_fan_sections = [s for s in (_model_fan_section(m) for m in models) if s is not None] if not predictions.is_empty() else []

mo.vstack(_fan_sections)
```

```{.marimo hide_code="true"}
mo.callout(mo.md(PER_MODEL_NOTES), kind="info") if PER_MODEL_NOTES else None
```
