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
VERSIONING_PATH = os.getenv("NOWCAST_VERSIONING_PARQUET")
EVAL_CONFIGS = json.loads(os.getenv("NOWCAST_EVAL_CONFIGS", "[]"))

_raw_scores = pl.read_parquet(os.getenv("NOWCAST_SCORES_PARQUET", "_local/nhsn_nowcast_scores.parquet"))
_backfill = {c: pl.lit(None, dtype=pl.Float64) for c in ("log_wis", "rel_log_wis") if c not in _raw_scores.columns}
scores = (
    _raw_scores
    .with_columns(
        model=pl.when(pl.col("nowcaster") == "null")
        .then(pl.lit("null"))
        .otherwise(pl.col("nowcaster") + "/" + pl.col("artifact_id").str.slice(0, 8)),
        **_backfill,
    )
    .filter(pl.col("rel_wis").is_not_null())
)
targets = scores["target"].unique().sort().to_list()
models = scores.filter(pl.col("nowcaster") != "null")["model"].unique().sort().to_list()
_predictions_path = os.getenv("NOWCAST_PREDICTIONS_PARQUET")
predictions = (
    pl.read_parquet(_predictions_path)
    if _predictions_path and os.path.exists(_predictions_path)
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
# Nowcast evaluation — {PIPELINE_ID.upper()}

Origin dates **{scores["origin_date"].min()}** – **{scores["origin_date"].max()}**,
{len(models)} model configuration(s), {scores["geo_value"].n_unique()} geo value(s).

{_COMMENTARY.get(PIPELINE_ID, "")}
""")
```

## Source versioning

```{.marimo hide_code="true"}
if VERSIONING_PATH and os.path.exists(VERSIONING_PATH):
    rev = pl.read_parquet(VERSIONING_PATH)

    nation_rev = rev.filter(pl.col("geo_type") == "nation")
    state_rev = rev.filter(pl.col("geo_type") == "state")

    _spread_base = alt.Chart(nation_rev).encode(
        x=alt.X("reference_date:T", title="Reference date", axis=alt.Axis(format="%Y-%m-%d", labelAngle=-45)),
        y=alt.Y("rel_spread:Q", title="Relative spread", axis=alt.Axis(format="%")),
    )
    spread_over_time = (
        alt.layer(_spread_base.mark_line(), _spread_base.mark_point(size=30))
        .properties(title="National relative spread over time (max−min)/max", width=700, height=200)
    )

    _max_revisions = int(state_rev["n_revisions"].quantile(0.99))
    rev_hist = (
        alt.Chart(state_rev.filter(pl.col("n_revisions") <= _max_revisions).select("n_revisions"))
        .mark_bar()
        .encode(
            x=alt.X("n_revisions:Q", bin=alt.Bin(maxbins=20), title="Revisions", axis=alt.Axis(tickBand="center")),
            y=alt.Y("count()", title="Count"),
        )
        .properties(title="State revision count distribution (≤99th pct)", width=280, height=180)
    )

    _max_weeks = int(state_rev["weeks_to_final"].quantile(0.99))
    weeks_hist = (
        alt.Chart(state_rev.filter(pl.col("weeks_to_final") <= _max_weeks).select("weeks_to_final"))
        .mark_bar()
        .encode(
            x=alt.X("weeks_to_final:Q", bin=alt.Bin(step=1), title="Weeks to final", axis=alt.Axis(tickBand="center")),
            y=alt.Y("count()", title="Count"),
        )
        .properties(title="State weeks-to-final distribution (≤99th pct)", width=280, height=180)
    )

    top_latency = (
        state_rev.filter(pl.col("n_revisions") > 1)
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
        .properties(title="20 most-revised geos (mean spread)", width=350, height=400)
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
summary = (
    scores.group_by("model", "target", "geo_type")
    .agg(
        pl.col("rel_wis").mean().round(3).alias("mean_rel_wis"),
        pl.col("rel_wis").std().round(3).alias("std_rel_wis"),
        pl.col("wis").mean().round(3).alias("mean_wis"),
        pl.col("ae_median").mean().round(3).alias("mean_ae_median"),
        pl.col("l1_calibration").mean().round(3).alias("mean_l1_calibration"),
        pl.col("rel_log_wis").mean().round(3).alias("mean_rel_log_wis"),
        pl.col("log_wis").mean().round(3).alias("mean_log_wis"),
        pl.len().alias("n_scored"),
    )
    .sort("target", "geo_type", "mean_rel_wis")
)

_config_rows = [
    {"model": cfg["model"], "signal": cfg["signal"], "artifact_id": cfg.get("artifact_id"), **cfg.get("params", {})}
    for cfg in EVAL_CONFIGS
    if cfg.get("model") != "null"
]
_configs_df = pl.DataFrame(_config_rows) if _config_rows else None

with pl.Config(tbl_rows=len(summary)):
    _summary_html = summary._repr_html_()

mo.vstack([
    mo.md("### Overall summary"),
    mo.Html(_summary_html),
    *([mo.md("### Model configurations"), mo.Html(_configs_df._repr_html_())] if _configs_df is not None else []),
])
```

```{.marimo hide_code="true"}
# (metric, ylabel, log_scale, baseline_y, color_scale)
_CROSS_METRICS = [
    ("rel_wis",        "Rel WIS",        True,  1.0,  alt.Scale(scheme="redblue", domainMid=1, reverse=True)),
    ("wis",            "WIS",            True,  None, alt.Scale(scheme="viridis", reverse=True)),
    ("ae_median",      "AE (median)",    True,  None, alt.Scale(scheme="viridis", reverse=True)),
    ("l1_calibration", "L1 calibration", False, 0.0,  alt.Scale(scheme="viridis", reverse=True)),
    ("rel_log_wis",    "Rel log-WIS",    True,  1.0,  alt.Scale(scheme="redblue", domainMid=1, reverse=True)),
    ("log_wis",        "Log-WIS",        True,  None, alt.Scale(scheme="viridis", reverse=True)),
]


def _cross_lag_chart(metric, ylabel, log_scale, baseline_y, stat="mean"):
    agg_fn = pl.col(metric).mean() if stat == "mean" else pl.col(metric).median()
    pre_filter = [pl.col("horizon").is_not_null(), pl.col(metric).is_not_null()]
    if log_scale:
        pre_filter.append(pl.col(metric) > 0)
    data = (
        scores
        .filter(*pre_filter)
        .group_by("model", "target", "horizon")
        .agg(agg_fn.alias("val"))
        .with_columns(lag=-pl.col("horizon"))
        .sort("lag")
    )
    y_enc = alt.Y("val:Q", title=ylabel, scale=alt.Scale(type="log") if log_scale else alt.Undefined)
    x_enc = alt.X("lag:Q", title="Lag (weeks)")
    _rule = (
        alt.Chart({"values": [{"y": baseline_y}]})
        .mark_rule(strokeDash=[4, 4], color="gray")
        .encode(y="y:Q")
        if baseline_y is not None else None
    )
    title = f"{ylabel} by lag ({stat})"
    if len(targets) > 1:
        line = alt.Chart().mark_line(point=True).encode(x=x_enc, y=y_enc, color=alt.Color("model:N"))
        layers = [line] + ([_rule] if _rule else [])
        return (
            alt.layer(*layers, data=data)
            .facet(facet=alt.Facet("target:N"), columns=2)
            .properties(title=title)
        )
    else:
        line = alt.Chart(data).mark_line(point=True).encode(x=x_enc, y=y_enc, color=alt.Color("model:N"))
        layers = [line] + ([_rule] if _rule else [])
        return alt.layer(*layers).properties(title=title, width=500, height=220)


def _cross_geo_heatmap(metric, ylabel, color_scale):
    data = (
        scores
        .filter(pl.col("geo_type") == "state", pl.col(metric).is_not_null())
        .group_by("model", "geo_value")
        .agg(
            pl.col(metric).mean().alias("mean_val"),
            pl.col(metric).std().alias("std_val"),
        )
        .sort("geo_value")
    )
    return (
        alt.Chart(data)
        .mark_rect()
        .encode(
            x=alt.X("geo_value:N", title="State"),
            y=alt.Y("model:N", title=None),
            color=alt.Color("mean_val:Q", title=f"Mean {ylabel}", scale=color_scale),
            tooltip=[
                "geo_value",
                "model",
                alt.Tooltip("mean_val:Q", format=".3f", title=f"Mean {ylabel}"),
                alt.Tooltip("std_val:Q", format=".3f", title=f"SD {ylabel}"),
            ],
        )
        .properties(title=f"Mean {ylabel} by state", width=700, height=max(100, 60 * len(models)))
    )


mo.vstack([
    mo.vstack([
        mo.md(f"#### {ylabel}"),
        mo.hstack([
            mo.vstack([
                mo.as_html(_cross_lag_chart(metric, ylabel, log_scale, baseline_y, stat="mean")),
                mo.as_html(_cross_lag_chart(metric, ylabel, log_scale, baseline_y, stat="median")),
            ]),
            mo.as_html(_cross_geo_heatmap(metric, ylabel, color_scale)),
        ]),
    ])
    for metric, ylabel, log_scale, baseline_y, color_scale in _CROSS_METRICS
])
```

```{.marimo hide_code="true"}
mo.callout(mo.md(CROSS_MODEL_NOTES), kind="info") if CROSS_MODEL_NOTES else None
```

## Per-model detail

```{.marimo hide_code="true"}
def _fan_chart(preds: pl.DataFrame, truth_series: pl.DataFrame, title: str) -> mo.Html:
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

    geo_facet_map = wide.select(["geo_value", "facet_label"]).unique()
    # Merge the broader truth series into wide as extra rows (null quantile columns)
    # so Vega-Lite's facet filter applies to it — a bare alt.Chart(separate_df) inside
    # a facet does NOT get facet-filtered, causing every panel to draw the full series.
    _q_cols = [c for c in wide.columns if c.startswith("q") and c[1:].isdigit()]
    truth_rows = (
        truth_series
        .filter(pl.col("target") == target_val)
        .join(geo_facet_map, on="geo_value", how="inner")
        .sort("target_end_date")
        .select(["facet_label", "geo_value", "target_end_date", "true_value"])
        .with_columns(
            [pl.lit(None, dtype=wide.schema[c]).alias(c) for c in _q_cols]
            + [pl.lit(None, dtype=pl.Float64).alias("as_of_value")]
        )
        .select(wide.columns)
    )
    wide_extended = pl.concat([wide, truth_rows], how="vertical")

    obs_df = (
        wide.select(["facet_label", "target_end_date", "true_value", "as_of_value"])
        .unpivot(
            on=["true_value", "as_of_value"],
            index=["facet_label", "target_end_date"],
            variable_name="obs_type",
            value_name="obs_value",
        )
        .with_columns(
            obs_type=pl.col("obs_type").replace({"true_value": "Final truth", "as_of_value": "As-of"})
        )
        .filter(pl.col("obs_value").is_not_null())
    )

    x_enc = alt.X(
        "target_end_date:T",
        title="Target date",
        axis=alt.Axis(format="%m-%d", labelAngle=-45),
    )
    _obs_color = alt.Color(
        "obs_type:N",
        scale=alt.Scale(domain=["Final truth", "As-of"], range=["firebrick", "darkorange"]),
        legend=alt.Legend(title="Observed"),
    )
    _obs_shape = alt.Shape(
        "obs_type:N",
        scale=alt.Scale(domain=["Final truth", "As-of"], range=["diamond", "triangle-up"]),
        legend=alt.Legend(title="Observed"),
    )

    _pred_filter = "isValid(datum.q05)"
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

    chart = alt.layer(
        *band_layers,
        alt.Chart().transform_filter("!isValid(datum.q50)").mark_line(
            color="firebrick", strokeWidth=1.5, strokeDash=[4, 2]
        ).encode(x=x_enc, y=alt.Y("true_value:Q", title="Value")),
        alt.Chart(obs_df).mark_point(size=60, filled=True).encode(
            x=x_enc,
            y=alt.Y("obs_value:Q", title="Value"),
            color=_obs_color,
            shape=_obs_shape,
        ),
        data=wide_extended,
    ).facet(
        facet=alt.Facet("facet_label:N", title=None),
        columns=3,
    ).properties(title=title)

    return mo.as_html(chart)


# (metric, ylabel, log_scale, baseline_y)
_MODEL_METRICS = [
    ("rel_wis",        "Rel WIS",        True,  1.0),
    ("wis",            "WIS",            True,  None),
    ("ae_median",      "AE (median)",    True,  None),
    ("l1_calibration", "L1 calibration", False, 0.0),
    ("rel_log_wis",    "Rel log-WIS",    True,  1.0),
    ("log_wis",        "Log-WIS",        True,  None),
]


def _model_lag_chart(df, model_name, metric, ylabel, log_scale, baseline_y):
    agg_exprs = [pl.col(metric).mean().alias("mean_val")]
    if not log_scale:
        agg_exprs.append(pl.col(metric).std().alias("std_val"))
    data = (
        df.filter(pl.col("horizon").is_not_null(), pl.col(metric).is_not_null())
        .group_by("target", "horizon")
        .agg(*agg_exprs)
        .with_columns(lag=-pl.col("horizon"))
        .sort("lag")
    )
    if not log_scale:
        data = data.with_columns(
            y_lo=(pl.col("mean_val") - pl.col("std_val")),
            y_hi=(pl.col("mean_val") + pl.col("std_val")),
        )
    y_enc = alt.Y("mean_val:Q", title=f"Mean {ylabel}", scale=alt.Scale(type="log") if log_scale else alt.Undefined)
    _color = alt.Color("target:N") if len(targets) > 1 else alt.Undefined
    _rule = (
        alt.Chart({"values": [{"y": baseline_y}]})
        .mark_rule(strokeDash=[4, 4], color="gray")
        .encode(y="y:Q")
        if baseline_y is not None else None
    )
    line = alt.Chart(data).mark_line(point=True).encode(
        x=alt.X("lag:Q", title="Lag (weeks)"), y=y_enc, color=_color,
    )
    layers = [line]
    if not log_scale:
        layers = [
            alt.Chart(data).mark_area(opacity=0.15).encode(
                x=alt.X("lag:Q"), y=alt.Y("y_lo:Q"), y2=alt.Y2("y_hi:Q"), color=_color,
            )
        ] + layers
    if _rule:
        layers.append(_rule)
    return alt.layer(*layers).properties(title=f"{model_name} — {ylabel} by lag (±1 SD)" if not log_scale else f"{model_name} — {ylabel} by lag", width=400, height=220)


def _model_over_time_chart(df, model_name, metric, ylabel, log_scale):
    agg_exprs = [pl.col(metric).mean().alias("mean_val")]
    if not log_scale:
        agg_exprs.append(pl.col(metric).std().alias("std_val"))
    data = (
        df.filter(pl.col(metric).is_not_null())
        .group_by("origin_date", "target")
        .agg(*agg_exprs)
        .sort("origin_date")
    )
    if not log_scale:
        data = data.with_columns(
            y_lo=(pl.col("mean_val") - pl.col("std_val")),
            y_hi=(pl.col("mean_val") + pl.col("std_val")),
        )
    y_enc = alt.Y("mean_val:Q", title=f"Mean {ylabel}", scale=alt.Scale(type="log") if log_scale else alt.Undefined)
    _color = alt.Color("target:N") if len(targets) > 1 else alt.Undefined
    line = alt.Chart(data).mark_line(point=True).encode(
        x=alt.X("origin_date:T", title="Origin date"), y=y_enc, color=_color,
    )
    layers = [line]
    if not log_scale:
        layers = [
            alt.Chart(data).mark_area(opacity=0.15).encode(
                x=alt.X("origin_date:T"), y=alt.Y("y_lo:Q"), y2=alt.Y2("y_hi:Q"), color=_color,
            )
        ] + layers
    return alt.layer(*layers).properties(title=f"{model_name} — {ylabel} over time" + (" (±1 SD)" if not log_scale else ""), width=500, height=200)


def _model_geo_bar(df, model_name, metric, ylabel):
    data = (
        df.filter(pl.col("geo_type") == "state", pl.col(metric).is_not_null())
        .group_by("geo_value")
        .agg(
            pl.col(metric).mean().alias("mean_val"),
            pl.col(metric).std().alias("std_val"),
        )
        .sort("mean_val")
    )
    if metric == "rel_wis":
        color_enc = alt.condition(
            alt.datum["mean_val"] < 1,
            alt.value("steelblue"),
            alt.value("salmon"),
        )
    else:
        color_enc = alt.value("steelblue")
    return (
        alt.Chart(data)
        .mark_bar()
        .encode(
            x=alt.X("mean_val:Q", title=f"Mean {ylabel}"),
            y=alt.Y("geo_value:N", sort="x", title=None),
            color=color_enc,
            tooltip=[
                "geo_value",
                alt.Tooltip("mean_val:Q", format=".3f", title=f"Mean {ylabel}"),
                alt.Tooltip("std_val:Q", format=".3f", title=f"SD {ylabel}"),
            ],
        )
        .properties(title=f"{model_name} — {ylabel} by state", width=300, height=600)
    )


def _model_section(model_name: str) -> mo.Html:
    df = scores.filter(pl.col("model") == model_name)

    metric_blocks = []
    for metric, ylabel, log_scale, baseline_y in _MODEL_METRICS:
        over_time = _model_over_time_chart(df, model_name, metric, ylabel, log_scale)
        lag_plot = _model_lag_chart(df, model_name, metric, ylabel, log_scale, baseline_y)
        geo_bar = _model_geo_bar(df, model_name, metric, ylabel)
        metric_blocks.append(mo.vstack([
            mo.md(f"**{ylabel}**"),
            mo.hstack([mo.as_html(over_time), mo.as_html(lag_plot)]),
            mo.as_html(geo_bar),
        ]))

    fan_elements = []
    if not predictions.is_empty():
        model_preds = predictions.filter(pl.col("model") == model_name)
        if not model_preds.is_empty():
            truth_series = (
                model_preds
                .filter(pl.col("true_value").is_not_null())
                .select(["target", "geo_value", "geo_type", "target_end_date", "true_value"])
                .unique()
                .sort("target_end_date")
            )
            rwis_rank = (
                model_preds
                .filter(pl.col("rel_wis").is_not_null())
                .group_by(["origin_date", "geo_value"])
                .agg(pl.col("rel_wis").mean().alias("mean_rwis"))
                .sort("mean_rwis")
            )
            best_pairs = rwis_rank.head(5).select(["origin_date", "geo_value"])
            worst_pairs = rwis_rank.tail(5).select(["origin_date", "geo_value"])
            fan_elements = [
                mo.md("**Top 5 nowcasts by rel_WIS** (model beat null the most)"),
                _fan_chart(
                    model_preds.join(best_pairs, on=["origin_date", "geo_value"]),
                    truth_series,
                    f"{model_name} — top 5 by rel_WIS",
                ),
                mo.md("**Bottom 5 nowcasts by rel_WIS** (model underperformed null the most)"),
                _fan_chart(
                    model_preds.join(worst_pairs, on=["origin_date", "geo_value"]),
                    truth_series,
                    f"{model_name} — bottom 5 by rel_WIS",
                ),
            ]

    return mo.vstack([
        mo.md(f"### {model_name}"),
        *metric_blocks,
        *fan_elements,
    ])


mo.vstack([_model_section(m) for m in models])
```

```{.marimo hide_code="true"}
mo.callout(mo.md(PER_MODEL_NOTES), kind="info") if PER_MODEL_NOTES else None
```
