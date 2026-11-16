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
from common.pipeline.nowcast.evaluation import (
    JOIN_COLS,
    REL_METRICS,
    build_fan_wide,
    build_scores,
    compute_coverage_data,
    compute_cross_geo_data,
    compute_cross_lag_data,
    compute_joint_over_time_data,
    compute_support_table,
    restrict_to_common_support,
    select_fan_pairs,
)
```

```{.marimo hide_code="true"}
PIPELINE_ID = os.getenv("NOWCAST_PIPELINE_ID", "nhsn")
GEO_TYPE = os.getenv("NOWCAST_GEO_TYPE", "state")
VERSIONING_PATH = os.getenv("NOWCAST_VERSIONING_PARQUET")
EVAL_CONFIGS = json.loads(os.getenv("NOWCAST_EVAL_CONFIGS", "[]"))
GENERATED_AT = os.getenv("NOWCAST_GENERATED_AT", "")
_EXCLUDE_GEOS = [tuple(pair) for pair in json.loads(os.getenv("NOWCAST_EXCLUDE_GEOS", "[]"))]

NULL_NOWCASTERS = {"null", "null_fill_forward"}
_raw_scores = pl.read_parquet(os.getenv("NOWCAST_SCORES_PARQUET", "_local/nhsn_nowcast_scores.parquet"))
_all_scores = build_scores(_raw_scores, NULL_NOWCASTERS, _EXCLUDE_GEOS or None)
# All comparisons use, for each lag, only the keys that every model scoring that lag has.
scores = restrict_to_common_support(_all_scores)
support_table = compute_support_table(_all_scores, scores, GEO_TYPE)
SCORING_EXCLUSIONS = json.loads(os.getenv("NOWCAST_SCORING_EXCLUSIONS", "[]"))
MAX_LATENCY_WEEKS = os.getenv("NOWCAST_MAX_LATENCY_WEEKS")
_stale_keys_path = os.getenv("NOWCAST_STALE_KEYS_PARQUET")
stale_keys = (
    pl.read_parquet(_stale_keys_path)
    if _stale_keys_path and os.path.exists(_stale_keys_path)
    else pl.DataFrame()
)
targets = scores["signal"].unique().sort().to_list()
models = scores.filter(~pl.col("nowcaster").is_in(list(NULL_NOWCASTERS)))["model"].unique().sort().to_list()
_predictions_path = os.getenv("NOWCAST_PREDICTIONS_PARQUET")
_max_prediction_value = float(os.getenv("NOWCAST_MAX_PREDICTION_VALUE", "inf"))
_predictions_raw = (
    pl.read_parquet(_predictions_path)
    if _predictions_path and os.path.exists(_predictions_path)
    else pl.DataFrame()
)
_Q_GROUP = ["model", "geo_type", "geo_value", "report_time", "reference_time", "signal"]
if not _predictions_raw.is_empty():
    predictions = (
        _predictions_raw
        .sort([*_Q_GROUP, "quantile_level"])
        .with_columns(pl.col("value").sort().over(_Q_GROUP))
    )
    if _max_prediction_value < float("inf"):
        predictions = predictions.with_columns(
            pl.when(pl.col("value").max().over(_Q_GROUP) > _max_prediction_value)
            .then(pl.lit(None, dtype=pl.Float64))
            .otherwise(pl.col("value"))
            .alias("value")
        )
else:
    predictions = _predictions_raw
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
    "nssp": (
        "NSSP emergency department visit percentages are revised as facilities backfill visits. "
        "Aggregate geos use the average-filled geomapping. "
        "`rel_wis` < 1 means the model beats the as-of snapshot null baseline. "
        "Negative horizons are nowcasts (predicting a week not yet fully reported)."
    ),
}

VERSIONING_NOTES = os.getenv("NOWCAST_VERSIONING_NOTES")
CROSS_MODEL_NOTES = os.getenv("NOWCAST_CROSS_MODEL_NOTES")
PER_MODEL_NOTES = os.getenv("NOWCAST_PER_MODEL_NOTES")

mo.md(f"""
# Nowcast evaluation — {PIPELINE_ID.upper()} ({GEO_TYPE}) · {", ".join(targets)}

Origin dates **{scores["report_time"].min()}** – **{scores["report_time"].max()}**,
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

### Left out of the comparisons

```{.marimo hide_code="true"}
def _geo_text(rule: dict) -> str:
    if rule.get("geo_type") and rule.get("geo_values"):
        return f"{rule['geo_type']} {', '.join(rule['geo_values'])}"
    return "all geos"


_window_lines = [
    f"- {rule['start']} to {rule['end']} ({_geo_text(rule)}): {rule.get('reason', '')}"
    for rule in SCORING_EXCLUSIONS
]
_exclusion_text = (
    "Scores whose report time or reference week is in a training exclusion window:\n\n" + "\n".join(_window_lines)
    if _window_lines
    else "No training exclusion windows."
)
_stale_geo = stale_keys.filter(pl.col("geo_type") == GEO_TYPE) if not stale_keys.is_empty() else stale_keys
if MAX_LATENCY_WEEKS is None:
    _stale_text = "No latency limit: all keys are compared."
elif _stale_geo.is_empty():
    _stale_text = f"No {GEO_TYPE} data was more than {MAX_LATENCY_WEEKS} weeks old at a report time."
else:
    _stale_text = (
        f"Report times at which the latest {GEO_TYPE} value was more than {MAX_LATENCY_WEEKS} weeks old"
        " (or the as-of data had no value). No nowcast has information there."
        " `latest_reference_time` is the latest reference week with a value at any of these report times."
    )
mo.vstack([
    mo.md(_exclusion_text),
    mo.md(_stale_text),
    *([mo.ui.table(_stale_geo.drop("signal", "geo_type"), selection=None)] if not _stale_geo.is_empty() else []),
])
```

## Cross-model comparison

```{.marimo hide_code="true"}
_fit_dates = (
    scores.filter(~pl.col("nowcaster").is_in(list(NULL_NOWCASTERS)))
    .group_by("artifact_id")
    .agg(
        pl.col("report_time").min().alias("fit_start"),
        pl.col("report_time").max().alias("fit_end"),
    )
)

def _flatten_params(params: dict) -> dict:
    return {
        k: json.dumps(v) if isinstance(v, (dict, list)) else v
        for k, v in params.items()
    }

_config_rows = [
    {
        "model": cfg["model"],
        "signal": cfg["signal"],
        "artifact_id": cfg.get("artifact_id"),
        "null_count": cfg.get("null_count", 0),
        "null_pct": cfg.get("null_pct", 0.0),
        **_flatten_params(cfg.get("params", {})),
    }
    for cfg in EVAL_CONFIGS
    if cfg.get("model") != "null" and cfg.get("signal") in targets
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


_support_pivot = (
    support_table.with_columns(
        cell=pl.format("{} / {} ({}%)", "n_compared", "n_scored", "pct_compared"),
        lag=pl.format("lag {}", "lag"),
    )
    .pivot(on="lag", index="model", values="cell", aggregate_function="first")
    .sort("model")
)

mo.vstack([
    *([_sticky_table_html(_configs_df)] if _configs_df is not None else []),
    mo.md(
        "### Compared keys per lag\n\n"
        "For each lag, the comparisons use only the keys that every model with scores at that lag has. "
        "Each cell is compared / scored keys."
    ),
    mo.ui.table(_support_pivot, selection=None),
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



def _cross_lag_chart(metric, ylabel, log_scale, baseline_y, stat="mean"):
    data = compute_cross_lag_data(scores, metric, GEO_TYPE, _model_config_lookup, NULL_NOWCASTERS, stat=stat)
    _sel = alt.selection_point(fields=["model"], bind="legend", toggle=True)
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
        line = alt.Chart().mark_line(point=True).encode(
            x=x_enc, y=y_enc, color=alt.Color("model:N"), tooltip=_tooltip,
            opacity=alt.condition(_sel, alt.value(1.0), alt.value(0.15)),
        )
        layers = [line] + ([_rule] if _rule else [])
        return (
            alt.layer(*layers, data=data)
            .add_params(_sel)
            .facet(facet=alt.Facet("signal:N"), columns=2)
            .properties(title=title)
        )
    else:
        line = alt.Chart(data).mark_line(point=True).encode(
            x=x_enc, y=y_enc, color=alt.Color("model:N"), tooltip=_tooltip,
            opacity=alt.condition(_sel, alt.value(1.0), alt.value(0.15)),
        )
        layers = [line] + ([_rule] if _rule else [])
        return alt.layer(*layers).add_params(_sel).properties(title=title, width=500, height=220)


def _cross_geo_heatmap(metric, ylabel, color_scale):
    data = compute_cross_geo_data(scores, metric, GEO_TYPE, _model_config_lookup)
    _sel = alt.selection_point(fields=["model"])
    return (
        alt.Chart(data)
        .mark_rect()
        .encode(
            x=alt.X("geo_value:N", title="Geo"),
            y=alt.Y("model:N", title=None),
            color=alt.Color("mean_val:Q", title=f"Mean {ylabel}", scale=color_scale),
            opacity=alt.condition(_sel, alt.value(1.0), alt.value(0.2)),
            tooltip=[
                "geo_value",
                "model",
                alt.Tooltip("mean_val:Q", format=".3f", title=f"Mean {ylabel}"),
                alt.Tooltip("std_val:Q", format=".3f", title=f"SD {ylabel}"),
                alt.Tooltip("config:N", title="Config"),
            ],
        )
        .add_params(_sel)
        .properties(title=f"Mean {ylabel} by {GEO_TYPE}", width=700, height=max(100, 35 * len(models)))
    )


def _joint_over_time_chart(metric, ylabel, log_scale, baseline_y):
    data = compute_joint_over_time_data(scores, metric, GEO_TYPE, _model_config_lookup)
    _sel = alt.selection_point(fields=["model"], bind="legend", toggle=True)
    y_enc = alt.Y("mean_val:Q", title=f"Mean {ylabel}", scale=alt.Scale(type="log", nice=False) if log_scale else alt.Undefined)
    _tooltip = [
        alt.Tooltip("model:N", title="Model"),
        alt.Tooltip("report_time:T", title="Origin date"),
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
            .encode(
                x=alt.X("report_time:T", title="Origin date"), y=y_enc, color=alt.Color("model:N"), tooltip=_tooltip,
                opacity=alt.condition(_sel, alt.value(1.0), alt.value(0.15)),
            )
        )
        layers = [line] + ([_rule] if _rule else [])
        return (
            alt.layer(*layers, data=data)
            .add_params(_sel)
            .facet(facet=alt.Facet("signal:N"), columns=2)
            .properties(title=f"{ylabel} over time ({GEO_TYPE})")
        )
    else:
        line = (
            alt.Chart(data)
            .mark_line(point=True)
            .encode(
                x=alt.X("report_time:T", title="Origin date"), y=y_enc, color=alt.Color("model:N"), tooltip=_tooltip,
                opacity=alt.condition(_sel, alt.value(1.0), alt.value(0.15)),
            )
        )
        layers = [line] + ([_rule] if _rule else [])
        return alt.layer(*layers).add_params(_sel).properties(title=f"{ylabel} over time ({GEO_TYPE})", width=700, height=250)


_coverage_horizons = json.loads(os.getenv("NOWCAST_COVERAGE_HORIZONS", "null"))
_global_coverage, _ace_by_geo = compute_coverage_data(coverage_data, _model_config_lookup, GEO_TYPE, coverage_horizons=_coverage_horizons)
if not _global_coverage.is_empty():
    _diag = (
        alt.Chart({"values": [{"x": 0.0, "y": 0.0}, {"x": 1.0, "y": 1.0}]})
        .mark_line(strokeDash=[4, 4], color="gray", strokeWidth=1)
        .encode(x=alt.X("x:Q"), y=alt.Y("y:Q"))
    )
    _cov_sel = alt.selection_point(fields=["model"], bind="legend", toggle=True)
    _rel_line = (
        alt.Chart()
        .mark_line(point=True)
        .encode(
            x=alt.X("quantile_level:Q", title="Nominal quantile", scale=alt.Scale(domain=[0, 1])),
            y=alt.Y("global_coverage:Q", title="Empirical coverage", scale=alt.Scale(domain=[0, 1])),
            color=alt.Color("model:N"),
            opacity=alt.condition(_cov_sel, alt.value(1.0), alt.value(0.15)),
            tooltip=[
                alt.Tooltip("model:N", title="Model"),
                alt.Tooltip("lag:O", title="Lag"),
                alt.Tooltip("quantile_level:Q", format=".2f", title="Nominal"),
                alt.Tooltip("global_coverage:Q", format=".3f", title="Empirical"),
                alt.Tooltip("total_obs:Q", format=",d", title="Obs"),
                alt.Tooltip("config:N", title="Config"),
            ],
        )
    )
    _reliability_chart = (
        alt.layer(_diag, _rel_line, data=_global_coverage)
        .add_params(_cov_sel)
        .facet(column=alt.Column("lag:O", title="Lag", sort="ascending"))
        .properties(title="Reliability diagram by lag")
    )
    _ace_heatmap = (
        alt.Chart(_ace_by_geo)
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
        mo.as_html(_reliability_chart),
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
                *([] if metric == "l1_calibration" else [mo.as_html(_cross_lag_chart(metric, ylabel, False, baseline_y, stat="median"))]),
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

    target_val = preds["signal"].unique().sort()[0]
    plot_df = preds.filter(pl.col("signal") == target_val)
    ctx_filtered = (
        context_series.filter(pl.col("signal") == target_val)
        if not context_series.is_empty()
        else context_series
    )

    wide_extended = build_fan_wide(plot_df, ctx_filtered)
    wide = wide_extended.filter(pl.col("q50").is_not_null())  # original rows only, for n_unique check

    x_enc = alt.X(
        "reference_time:T",
        title="Target date",
        axis=alt.Axis(format="%m-%d", labelAngle=-45),
    )

    _pred_filter = "isValid(datum.q50)"
    if wide["reference_time"].n_unique() == 1:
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
    .select(["signal", "report_time", "reference_time", "geo_type", "geo_value", pl.col("wis").alias("null_wis")])
    .unique(subset=["signal", "report_time", "reference_time", "geo_type", "geo_value"])
)


def _model_fan_section(model_name: str):
    model_preds = predictions.filter(pl.col("model") == model_name, pl.col("geo_type") == GEO_TYPE)
    if model_preds.is_empty():
        return None
    model_context = (
        context_data.filter(pl.col("model") == model_name, pl.col("geo_type") == GEO_TYPE)
        if not context_data.is_empty()
        else pl.DataFrame(schema={"report_time": pl.Date, "geo_type": pl.String, "geo_value": pl.String, "signal": pl.String, "reference_time": pl.Date, "true_value": pl.Float64, "as_of_value": pl.Float64})
    )

    available_pairs = model_preds.select(["report_time", "geo_value"]).unique()
    revision_by_pair = (
        model_preds.select(["report_time", "geo_value", "max_abs_revision"])
        .unique(subset=["report_time", "geo_value"])
        if "max_abs_revision" in model_preds.columns
        else pl.DataFrame(schema={"report_time": pl.Date, "geo_value": pl.String, "max_abs_revision": pl.Float64})
    )
    # Rank over ALL scored data (not just available_pairs) so selection isn't
    # constrained by what the DAG happened to pre-load into predictions.
    _per_geo_rank = (
        scores
        .filter(pl.col("model") == model_name, pl.col("geo_type") == GEO_TYPE, pl.col("wis") > 0)
        .join(_null_wis_for_scores, on=["signal", "report_time", "reference_time", "geo_type", "geo_value"], how="left")
        .filter(pl.col("null_wis").is_not_null(), pl.col("null_wis") > 0)
        .group_by(["report_time", "geo_value"])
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
        .group_by("report_time")
        .agg(
            pl.col("geo_rwis").median().alias("mean_rwis"),
            pl.col("mean_wis").median().alias("mean_wis"),
            pl.col("mean_ae").median().alias("mean_ae"),
        )
        .join(
            revision_by_pair
            .group_by("report_time")
            .agg(pl.col("max_abs_revision").max().alias("max_abs_revision")),
            on="report_time",
            how="left",
        )
    )

    def _pairs(col: str, descending: bool = False, nn: int = 2, min_gap_days: int = 28) -> pl.DataFrame:
        return select_fan_pairs(pair_rank, _per_geo_rank, available_pairs, revision_by_pair, col, descending, nn, min_gap_days)

    def _chart(pairs: pl.DataFrame, label: str) -> mo.Html:
        return _fan_chart(
            model_preds.join(pairs, on=["report_time", "geo_value"]),
            model_context.join(pairs, on=["report_time", "geo_value"]),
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
