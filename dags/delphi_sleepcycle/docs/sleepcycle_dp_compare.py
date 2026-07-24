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
    import marimo as mo
    import polars as pl
    import altair as alt

    return alt, mo, pl


@app.cell
def _(pl):
    # This file is expected to come from either a tarball or you can pull one from the S3 bucket after running the pipeline
    RAW_PATH = "_local/s_raw_table.parquet"
    # This file can be created by dumping the sleepcycle versioning table to a Parquet file.
    # This tool can help 'uv run tools/etl_utils.py dump-table --help'
    #   'uv run tools/etl_utils.py dump-table "sleepcycle_versioned.main"'
    PARQUET_PATH = "_local/sleepcycle_versioned_main.parquet"
    # The pipeline's noised *count* table -- the true Laplace draw in count space,
    # pre-clip and pre-percent (so the noised count can be negative). Dump with:
    #   'uv run tools/etl_utils.py dump-table \
    #      "sleepcycle.sleepcycle_noised_<file_ts>" -o _local/sleepcycle_noised.parquet'
    NOISED_COUNTS_PATH = "_local/sleepcycle_noised.parquet"

    raw = pl.read_csv(RAW_PATH).with_columns(
        pl.col("date").str.to_date(),
        # raw geoid is an int; pad to 5-char FIPS to match geo_value
        pl.col("county_geoid").cast(pl.String).str.zfill(5).alias("geo_value"),
    )
    noised = pl.read_parquet(PARQUET_PATH).filter(~pl.col("is_deleted"), pl.col("geo_type") == "county")
    # County numerator only; the user_count denominator rows ride through unnoised.
    noised_counts = pl.read_parquet(NOISED_COUNTS_PATH).filter(pl.col("measure") == "pct_cough_2_plus")
    return noised, noised_counts, raw


@app.cell
def _(mo):
    mo.md(r"""
    ## Noise scale vs county size

    The Laplace noise has constant spread on the *count* (b = 1/4, sd ≈ 0.354
    counts), so on the percent scale the noise sd is `100 · 0.354 / n`:

    | mean user_count | percent-scale noise sd |
    |---|---|
    | 8220 (LA) | ~0.004 pp |
    | 100 | ~0.35 pp |
    | 8 (St. Martin LA, 22099) | ~4.4 pp |
    | 1 (Boone NE, 31011) | ~35 pp |

    Large counties getting near-zero relative noise is by design: the privacy
    unit is a person, whose influence on the count ($\Delta$=1) doesn't depend on
    county size. Below: spot-checks for two small counties with full day
    coverage.
    """)
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## Spot checks

    Raw percent vs published (dp-noised) percent per day, with the noise in
    percentage points. Counts can be backed out as `pct / 100 * user_count`.
    Los Angeles (06037, n≈8000) for the large-county baseline, then St. Martin
    LA (22099, n≈8) and Boone NE (31011, n≈1) where the noise is visible.
    """)
    return


@app.cell
def _(noised, noised_counts, pl, raw):
    def spot_check(fips: str) -> pl.DataFrame:
        # Count-space columns make the DP draw visible where the percent hides it:
        #   raw_value     -- raw numerator count (pct/100 * user_count)
        #   noised_count  -- the TRUE noised count straight from the pipeline's
        #                    noised table: raw_value + Laplace(u, scale), pre-clip,
        #                    so it can be negative
        #   noise_count   -- the Laplace draw itself (noised_count - raw_value)
        #   noised_value  -- count backed out from the *published* (clipped) percent;
        #                    floors at 0, so it diverges from noised_count whenever
        #                    the draw pushed the count below 0 (or the prop above 1)
        # On the percent scale the noise is noise_count / n, hence invisible for
        # large-n counties and clipped away for zero-count small-n rows.
        return (
            raw.filter(pl.col("geo_value") == fips)
            .select(
                pl.col("date").alias("time_value"),
                "user_count",
                pl.col("pct_cough_2_plus").alias("raw_pct"),
                (pl.col("pct_cough_2_plus") / 100.0 * pl.col("user_count")).alias("raw_value"),
            )
            .join(
                noised.filter(
                    pl.col("geo_value") == fips,
                    pl.col("signal") == "pct_cough_2_plus",
                ).select("time_value", pl.col("value").alias("noised_pct")),
                on="time_value",
            )
            .join(
                noised_counts.filter(pl.col("geo_value") == fips).select(
                    "time_value",
                    pl.col("value").alias("noised_count"),
                    "u",
                    "scale",
                ),
                on="time_value",
            )
            .with_columns(
                (pl.col("noised_pct") - pl.col("raw_pct")).alias("noise_pp"),
                (pl.col("noised_pct") / 100.0 * pl.col("user_count")).alias("noised_value"),
                (pl.col("noised_count") - pl.col("raw_value")).alias("noise_count"),
            )
            .select(
                "time_value",
                "user_count",
                "raw_value",
                "noised_count",
                "noise_count",
                "noised_value",
                "raw_pct",
                "noised_pct",
                "noise_pp",
                "u",
                "scale",
            )
            .sort("time_value", descending=True)
        )

    spot_la = spot_check("06037")
    spot_st_martin = spot_check("22099")
    spot_boone = spot_check("31011")
    return spot_boone, spot_la, spot_st_martin


@app.cell
def _(spot_la):
    spot_la
    return


@app.cell
def _(spot_st_martin):
    spot_st_martin
    return


@app.cell
def _(spot_boone):
    spot_boone
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## Time series: raw vs dp-noised vs dp-noised + 7dav
    """)
    return


@app.cell
def _(alt, noised, pl, raw):
    # Trim to recent history; the full range is too crowded to read.
    PLOT_START = pl.date(2025, 1, 1)
    _names = dict(raw.select("geo_value", "county_name").unique().iter_rows())

    def plot_ts(fips: str):
        raw_ts = raw.filter(pl.col("geo_value") == fips, pl.col("date") >= PLOT_START).select(
            pl.col("date").alias("time_value"),
            pl.col("pct_cough_2_plus").alias("value"),
            pl.lit("raw").alias("series"),
        )
        dp_ts = noised.filter(pl.col("geo_value") == fips, pl.col("time_value") >= PLOT_START).select(
            "time_value",
            "value",
            pl.when(pl.col("signal") == "pct_cough_2_plus")
            .then(pl.lit("dp-noised"))
            .otherwise(pl.lit("dp-noised + 7dav"))
            .alias("series"),
        )
        plot_df = pl.concat([raw_ts, dp_ts])
        return (
            alt.Chart(plot_df)
            .mark_line(point=True)
            .encode(
                x="time_value:T",
                y=alt.Y("value:Q", title="pct_cough_2_plus"),
                color=alt.Color("series:N", sort=["raw", "dp-noised", "dp-noised + 7dav"]),
                tooltip=["time_value:T", "series:N", "value:Q"],
            )
            .properties(
                title=f"Sleepcycle pct_cough_2_plus — {_names.get(fips, '')} ({fips})",
                width=800,
                height=400,
            )
        )

    return (plot_ts,)


@app.cell
def _(plot_ts):
    plot_ts("06037")
    return


@app.cell
def _(plot_ts):
    plot_ts("22099")
    return


@app.cell
def _(plot_ts):
    plot_ts("31011")
    return


@app.cell
def _():
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()
