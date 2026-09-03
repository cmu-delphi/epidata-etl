# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "altair==6.2.1",
#     "marimo>=0.23.9",
#     "polars==1.41.2",
# ]
# ///

import marimo

__generated_with = "0.23.9"
app = marimo.App(width="medium")


@app.cell
def _():
    import re

    import marimo as mo
    import polars as pl
    import altair as alt

    return alt, mo, pl, re


@app.cell
def _(mo):
    mo.md(r"""
    # Quartz COVID-19 antigen test -- independent validation

    There is no real Quartz data to validate against (private source, no
    credentials available while building this pipeline -- see
    `INDICATOR_ANALYSIS_SUMMARY.md`). What this notebook does instead:
    re-derive the SQL pipeline's math (age binning is upstream of this,
    already baked into the dumped counts) **independently in Python**, from
    the pipeline's own published output plus the crosswalk it used, and check
    that the two implementations agree. This catches transcription bugs
    between the ported formulas and their SQL encoding; it does **not**
    validate that the formulas are the right ones, or that the pipeline
    behaves sensibly on real-world data shapes -- only real data can do that.

    ## Getting the inputs

    Run the full pipeline against a synthetic (or, eventually, real) CSV
    drop first (see `INDICATOR_ANALYSIS_SUMMARY.md` for how the synthetic
    fixture used during development was built), then dump the two tables
    this notebook reads:

    ```sh
    uv run tools/etl_utils.py dump-table "quartz_versioned.main_latest" \
      --profile local -o _local/quartz_covid_versioned_main_latest.parquet

    uv run tools/etl_utils.py dump-table "geomap.crosswalk_20251017_pairs" \
      --profile local \
      --query "SELECT from_val AS zip, to_type, to_val, pop FROM geomap.crosswalk_20251017_pairs WHERE from_type='zip' AND to_type IN ('state','county')" \
      -o _local/quartz_crosswalk_zip_state_county.parquet
    ```

    (bump the crosswalk version in both the query and `CROSSWALK_VERSION` below if `constants.py` has moved on)
    """)
    return


@app.cell
def _(pl):
    VERSIONED_PATH = "_local/quartz_covid_versioned_main_latest.parquet"
    CROSSWALK_PATH = "_local/quartz_crosswalk_zip_state_county.parquet"
    MIN_OBS = 50  # dags/delphi_quartz/utils/constants.py::MIN_OBS

    # quartz_versioned.main_latest is now shared with the flu assay (covid+flu
    # consolidated into one pipeline/schema, 2026-09-02 -- see
    # INDICATOR_ANALYSIS_SUMMARY.md), so filter to covid_ag_* here rather than
    # in the dump query -- keeps the same dump command usable for a flu pass too.
    long_df = pl.read_parquet(VERSIONED_PATH).filter(pl.col("signal").str.starts_with("covid_ag_"))
    crosswalk = pl.read_parquet(CROSSWALK_PATH)
    return MIN_OBS, crosswalk, long_df


@app.cell
def _(mo):
    mo.md(r"""
    ## Unpack signal names

    Signals are named `covid_ag_{metric}` (see `constants.py::signal_name`)
    -- `age_group` is its own column in `long_df` already (2026-09-03:
    switched from a `_{age_group}` signal-name suffix to a real column,
    matching pophive/nickel), not something to parse out of the signal
    string. Pivot the long `(signal, geo_type, geo_value, age_group,
    time_value) -> value` table into one row per `(geo_type, geo_value,
    age_group, time_value)` with a column per metric, which every check below
    builds on.
    """)
    return


@app.cell
def _(long_df, pl, re):
    METRIC_RE = re.compile(r"^covid_ag_(num_tests|num_positive|raw_pct_positive|smoothed_pct_positive)$")

    def _metric(s: str) -> str:
        m = METRIC_RE.match(s)
        return m.group(1)

    parsed = long_df.with_columns(
        pl.col("signal").map_elements(_metric, return_dtype=pl.String).alias("metric"),
    )
    wide = parsed.pivot(on="metric", index=["geo_type", "geo_value", "age_group", "time_value"], values="value")
    # On a dump with no smoothed signal published yet (e.g. day one after a
    # fresh install/wipe -- see INDICATOR_ANALYSIS_SUMMARY.md's "why skip
    # smoothed signals on the first run" note), the pivot has no
    # smoothed_pct_positive column at all rather than an all-null one. Add it
    # so the checks below don't have to special-case that.
    if "smoothed_pct_positive" not in wide.columns:
        wide = wide.with_columns(pl.lit(None, dtype=pl.Float64).alias("smoothed_pct_positive"))
    return (wide,)


@app.cell
def _(mo):
    mo.md(r"""
    ## Check 1: Jeffreys-corrected raw percent-positive

    `raw_pct_positive = 100 * (num_positive + 0.5) / (num_tests + 1)`
    (`data_tools.raw_positive_prop`), recomputed straight from the published
    `num_tests`/`num_positive` counts and compared to the published
    `raw_pct_positive` -- should match to floating-point precision everywhere
    it was published.
    """)
    return


@app.cell
def _(pl, wide):
    def jeffreys(tests: "pl.Expr", positive: "pl.Expr") -> "pl.Expr":
        return 100.0 * (positive + 0.5) / (tests + 1.0)

    raw_check = wide.with_columns(jeffreys(pl.col("num_tests"), pl.col("num_positive")).alias("recomputed_raw_pct"))
    raw_mismatches = raw_check.filter(
        pl.col("raw_pct_positive").is_not_null()
        & ((pl.col("recomputed_raw_pct") - pl.col("raw_pct_positive")).abs() > 1e-6)
    )
    return jeffreys, raw_check, raw_mismatches


@app.cell
def _(mo, raw_mismatches):
    mo.md(f"**Raw pct_positive mismatches: {raw_mismatches.height}** (expect 0)")
    return


@app.cell
def _(raw_mismatches):
    raw_mismatches
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## Check 2: 7-day pooled smoothed percent-positive (nation / hhs / state)

    `smoothed_pct_positive` sums `num_tests`/`num_positive` over a trailing
    7-day window per `(geo_type, geo_value, age_group)`, then applies the same
    Jeffreys correction (`data_tools.smoothed_positive_prop`). Only
    non-county geo types are checked here -- county also borrows from its
    parent state (Check 4).
    """)
    return


@app.cell
def _(jeffreys, pl, wide):
    # Calendar-date-bounded window (rolling_sum_by, not a plain row-count
    # rolling_sum): the published data isn't one clean daily sequence -- it's
    # built up across disconnected pipeline runs on different real/synthetic
    # calendar dates, with real gaps of days to weeks between them. A
    # row-count-based window silently reaches past those gaps into whatever
    # older rows happen to exist, overcounting the true trailing 7 days (this
    # was a real bug here, caught by the first real-data run: 2026-09-02,
    # see INDICATOR_ANALYSIS_SUMMARY.md). window_size="6d" + closed="both" on
    # time_value gives an inclusive [t-6d, t] span -- 7 calendar days total,
    # matching insert_smoothed_signal*.sql's own `time_value >= MIN(today) -
    # INTERVAL '{pool_window_days} days'` bound exactly.
    pooled = wide.sort(["geo_type", "geo_value", "age_group", "time_value"]).with_columns(
        pl.col("num_tests").rolling_sum_by("time_value", window_size="6d", closed="both").over(["geo_type", "geo_value", "age_group"]).alias("pooled_tests"),
        pl.col("num_positive").rolling_sum_by("time_value", window_size="6d", closed="both").over(["geo_type", "geo_value", "age_group"]).alias("pooled_positive"),
    )
    pooled = pooled.with_columns(jeffreys(pl.col("pooled_tests"), pl.col("pooled_positive")).alias("recomputed_smoothed_pct"))

    noncounty_pooled = pooled.filter(pl.col("geo_type") != "county")
    smoothed_mismatches = noncounty_pooled.filter(
        pl.col("smoothed_pct_positive").is_not_null()
        & ((pl.col("recomputed_smoothed_pct") - pl.col("smoothed_pct_positive")).abs() > 1e-6)
    )
    return noncounty_pooled, pooled, smoothed_mismatches


@app.cell
def _(mo, smoothed_mismatches):
    mo.md(f"**Non-county smoothed pct_positive mismatches: {smoothed_mismatches.height}** (expect 0)")
    return


@app.cell
def _(smoothed_mismatches):
    smoothed_mismatches
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## Check 3: MIN_OBS suppression invariant (all geo types)

    A cell should be published (raw or smoothed) if and only if its pooled
    test count meets `MIN_OBS`. Note: on a pipeline's very first-ever run,
    smoothed signals are skipped entirely regardless of count (the versioned
    table doesn't exist yet to read history from -- see
    `INDICATOR_ANALYSIS_SUMMARY.md`'s "Order of processing" section), so a
    first-day row can legitimately have `pooled_tests >= MIN_OBS` with no
    published smoothed value. That shows up below as an expected
    inconsistency, not a bug -- cross-check its `time_value` against the
    earliest date in `long_df` before treating any smoothed-threshold
    mismatch as real.
    """)
    return


@app.cell
def _(MIN_OBS, pl, wide):
    raw_threshold_violations = wide.filter(
        ((pl.col("num_tests") >= MIN_OBS) & pl.col("raw_pct_positive").is_null())
        | ((pl.col("num_tests") < MIN_OBS) & pl.col("raw_pct_positive").is_not_null())
    )
    return (raw_threshold_violations,)


@app.cell
def _(mo, raw_threshold_violations):
    mo.md(f"**Raw suppression-threshold violations: {raw_threshold_violations.height}** (expect 0)")
    return


@app.cell
def _(raw_threshold_violations):
    raw_threshold_violations
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## Check 4: county-level geographic borrowing

    The most intricate, least-exercised piece of this port (see
    `insert_smoothed_signal_county.sql`'s header comment). Re-derive, in
    Python:

    1. **Parent state per county** -- whichever state gets the single
       largest population weight among the zip->state pairs for that
       county's own zips (`DISTINCT ON (county) ORDER BY county, state.pop
       DESC` in SQL; ported from `geo_maps.add_parent_state`).
    2. **Borrow proportion** -- `borrow_tests = min(max(MIN_OBS -
       county_pooled_tests, 0), county_pooled_tests)` (capped by the
       county's own pooled count, not just the shortfall to `MIN_OBS` --
       this cap is intentional, see `data_tools._geographical_pooling`),
       `borrow_prop = min(borrow_tests / parent_pooled_tests, 1)`.
    3. **Blend**: `final = county_pooled + borrow_prop * parent_pooled`, then
       Jeffreys, then the same `MIN_OBS` gate.
    """)
    return


@app.cell
def _(MIN_OBS, crosswalk, jeffreys, pl, pooled):
    _county = pooled.filter((pl.col("geo_type") == "county")).select(
        "geo_value", "age_group", "time_value", "pooled_tests", "pooled_positive", "smoothed_pct_positive"
    )
    _state_pooled = (
        pooled.filter(pl.col("geo_type") == "state")
        .select(
            pl.col("geo_value").alias("state_id"),
            "age_group",
            "time_value",
            pl.col("pooled_tests").alias("parent_tests"),
            pl.col("pooled_positive").alias("parent_positive"),
        )
    )

    _zip_county = crosswalk.filter(pl.col("to_type") == "county").select("zip", pl.col("to_val").alias("county"))
    _zip_state = crosswalk.filter(pl.col("to_type") == "state").select("zip", pl.col("to_val").alias("state_id"), "pop")
    parent_state = (
        _zip_county.join(_zip_state, on="zip")
        .sort(["county", "pop"], descending=[False, True])
        .group_by("county", maintain_order=True)
        .first()
        .select("county", "state_id")
    )

    def _borrow_prop(pooled_tests: "pl.Expr", parent_tests: "pl.Expr") -> "pl.Expr":
        return (
            pl.when(pooled_tests.is_null() | (pooled_tests == 0) | parent_tests.is_null() | (parent_tests == 0))
            .then(0.0)
            .otherwise(
                pl.min_horizontal(
                    pl.max_horizontal(MIN_OBS - pooled_tests, 0.0).clip(upper_bound=pooled_tests) / parent_tests,
                    1.0,
                )
            )
        )

    borrowed = (
        _county.join(parent_state, left_on="geo_value", right_on="county", how="left")
        .join(_state_pooled, on=["state_id", "age_group", "time_value"], how="left")
        .with_columns(_borrow_prop(pl.col("pooled_tests"), pl.col("parent_tests")).alias("borrow_prop"))
        .with_columns(
            (pl.col("pooled_tests") + pl.col("borrow_prop").fill_null(0) * pl.col("parent_tests").fill_null(0)).alias("final_tests"),
            (pl.col("pooled_positive") + pl.col("borrow_prop").fill_null(0) * pl.col("parent_positive").fill_null(0)).alias("final_positive"),
        )
        .with_columns(jeffreys(pl.col("final_tests"), pl.col("final_positive")).alias("recomputed_smoothed_pct"))
    )

    county_value_mismatches = borrowed.filter(
        pl.col("smoothed_pct_positive").is_not_null()
        & ((pl.col("recomputed_smoothed_pct") - pl.col("smoothed_pct_positive")).abs() > 1e-6)
    )
    county_threshold_violations = borrowed.filter(
        ((pl.col("final_tests") >= MIN_OBS) & pl.col("smoothed_pct_positive").is_null())
        | ((pl.col("final_tests") < MIN_OBS) & pl.col("smoothed_pct_positive").is_not_null())
    )
    return borrowed, county_threshold_violations, county_value_mismatches, parent_state


@app.cell
def _(county_value_mismatches, mo):
    mo.md(f"**County borrowed-value mismatches (wherever published): {county_value_mismatches.height}** (expect 0)")
    return


@app.cell
def _(county_value_mismatches):
    county_value_mismatches
    return


@app.cell
def _(county_threshold_violations, mo):
    mo.md(
        f"**County threshold violations: {county_threshold_violations.height}** "
        "(expect only first-day bootstrap rows -- see Check 3's caveat; inspect below)"
    )
    return


@app.cell
def _(county_threshold_violations):
    county_threshold_violations.sort("time_value")
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## Time series: raw vs smoothed, by state

    A visual spot-check across whichever states are present in the dump.
    """)
    return


@app.cell
def _(alt, pl, wide):
    def plot_state(geo_value: str):
        _ts = (
            wide.filter((pl.col("geo_type") == "state") & (pl.col("geo_value") == geo_value) & (pl.col("age_group") == "total"))
            .select("time_value", "raw_pct_positive", "smoothed_pct_positive")
            .unpivot(index="time_value", on=["raw_pct_positive", "smoothed_pct_positive"], variable_name="series", value_name="value")
            .drop_nulls("value")
        )
        return (
            alt.Chart(_ts)
            .mark_line(point=True)
            .encode(
                x="time_value:T",
                y=alt.Y("value:Q", title="pct_positive"),
                color="series:N",
                tooltip=["time_value:T", "series:N", "value:Q"],
            )
            .properties(title=f"covid_ag pct_positive -- state {geo_value}", width=700, height=350)
        )

    return (plot_state,)


@app.cell
def _(mo, pl, plot_state, wide):
    _states = wide.filter(pl.col("geo_type") == "state")["geo_value"].unique().sort().to_list()
    mo.vstack([plot_state(s) for s in _states]) if _states else mo.md("_No state-level rows in this dump._")
    return


if __name__ == "__main__":
    app.run()
