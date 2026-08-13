# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "marimo",
#     "polars",
#     "numpy",
#     "plotnine",
#     "pyarrow==24.0.0",
# ]
# ///

import marimo

__generated_with = "0.23.8"
app = marimo.App(width="medium")


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Differential privacy application to binomial proportions

    ## Simulations

    Python/Marimo translation of `short_simulations.Rmd`.

    Library mapping from the original R:

    - `readr` / `dplyr` -> `polars`
    - `rmutil::rlaplace` -> `numpy.random.laplace` (same scale `b` parameterization)
    - `stats::weighted.mean` -> polars weighted-mean expression
    - `purrr::map_dbl(... min/max ...)` -> `numpy.clip`
    - `ggplot2` -> `plotnine` (near 1:1 grammar of graphics)
    - `GenBinomApps` -> dropped (imported but never used in the original)
    """)
    return


@app.cell
def _():
    import hashlib
    import hmac

    import marimo as mo
    import numpy as np
    import polars as pl
    from plotnine import (
        aes,
        geom_boxplot,
        geom_point,
        geom_violin,
        ggplot,
        labs,
    )

    return aes, geom_boxplot, geom_point, geom_violin, ggplot, labs, mo, np, pl


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### What is the range of values noised proportions can take?
    """)
    return


@app.cell
def _(np, pl):
    def generate_data_over_props(
        # Any value, but we're mostly interested in 1 or 7 days
        days_in_window: int = 1,
        # "person" or "event"
        privacy_level: str = "person",
        # A theoretically pretty safe epsilon is 1
        epsilon_ref: float = 1,
        n_geos: int = 1,
        target_props: list[float] | None = None,
        # Sample size *per day* we want to treat as default
        n_ref: float = 1700,
        seed: int = 0,
        # Should we trim values to be within 0 and 1? Useful for percentages
        threshold: bool = True,
    ) -> pl.DataFrame:
        """Generate noised proportions and corresponding standard errors for a
        range of target proportions.

        Output includes the reference proportion (target proportion) and the
        standard error (what the standard error would have been with no added
        noise).
        """
        if target_props is None:
            target_props = [p / 10000 for p in (2, 15, 50, 200, 1000)]

        rng = np.random.default_rng(seed)

        # how many times to draw noise for a good plot
        draws = 1000

        # How many times can a single person maximally contribute samples per day?
        n_personobs_per_day = 1

        # sample size of synthetic data. Defined with respect to a 1-day window
        n = n_ref * days_in_window
        epsilon = epsilon_ref / (days_in_window * n_geos)

        # How much does removing one obs (person or event) maximally change the
        # proportion?
        if privacy_level == "person":
            # Removing all of a person's contributions within the window
            sensitivity = n_personobs_per_day * days_in_window / n
        elif privacy_level == "event":
            # Removing a _single_ obs out of all obs
            sensitivity = 1 / n
        else:
            raise ValueError(f"unknown privacy_level: {privacy_level!r}")

        frames = []
        for p in target_props:
            prop = p
            # Draw noise from a Laplacian distribution. rmutil's scale `s` matches
            # numpy's `scale` (b) directly.
            noise = rng.laplace(loc=0.0, scale=sensitivity / epsilon, size=draws)

            # After adding noise, keep prop from going below 0 or over 1
            if threshold:
                prop_with_noise = np.clip(prop + noise, 0.0, 1.0)
            else:
                prop_with_noise = prop + noise

            # Wald (normal approximation) formula
            stderr = np.sqrt(prop * (1 - prop) / n)
            stderr_with_noise = np.sqrt(
                (prop_with_noise * (1 - prop_with_noise) / (n + 1))
                + 2 * (sensitivity / epsilon) ** 2
            )

            frames.append(
                pl.DataFrame(
                    {
                        "target_prop": prop,
                        "prop_with_noise": prop_with_noise,
                        "stderr": stderr,
                        "stderr_with_noise": stderr_with_noise,
                    }
                )
            )

        return pl.concat(frames, how="vertical")

    return (generate_data_over_props,)


@app.cell
def _(np, pl):
    def generate_data_over_props_vectorized(
        df: pl.DataFrame,
        *,
        target_col: str = "target_prop",
        n_col: str = "n",
        days_in_window: int = 1,
        privacy_level: str = "person",
        epsilon_ref: float = 1.0,
        n_geos: int = 1,
        draws: int = 1000,
        threshold: bool = True,
        seed: int = 0,
    ) -> pl.DataFrame:
        """Vectorized counterpart to `generate_data_over_props`.

        Instead of looping one (geo, time) row at a time and drawing `draws`
        Laplace samples each, draw the whole (n_rows x draws) noise matrix in
        one shot with a per-row scale, then explode to long format. This avoids
        the per-row DataFrame construction + concat that dominates the loop.

        Same noise *distribution* per row as the scalar version (moments match);
        the exact draws differ because we use one RNG stream instead of
        reseeding per row, which is irrelevant for a spread plot.

        `df` carries one row per (geo, time) with the target proportion in
        `target_col` and the per-row sample size in `n_col`. Every other column
        (geo, time, state, ...) is passed through and broadcast across draws.
        """
        prop = df[target_col].to_numpy()
        n = df[n_col].to_numpy() * days_in_window
        epsilon = epsilon_ref / (days_in_window * n_geos)
        if privacy_level == "person":
            sensitivity = days_in_window / n
        elif privacy_level == "event":
            sensitivity = 1.0 / n
        else:
            raise ValueError(f"unknown privacy_level: {privacy_level!r}")
        scale = sensitivity / epsilon  # (n_rows,)

        rng = np.random.default_rng(seed)
        noise = rng.laplace(0.0, 1.0, size=(prop.size, draws)) * scale[:, None]
        prop_with_noise = prop[:, None] + noise
        if threshold:
            prop_with_noise = np.clip(prop_with_noise, 0.0, 1.0)

        stderr = np.sqrt(prop * (1 - prop) / n)  # (n_rows,)
        stderr_with_noise = np.sqrt(
            prop_with_noise * (1 - prop_with_noise) / (n[:, None] + 1)
            + 2 * scale[:, None] ** 2
        )
        index = np.broadcast_to(np.arange(1, draws + 1), prop_with_noise.shape)

        rename = {}
        if target_col != "target_prop":
            rename[target_col] = "target_prop"
        if n_col != "n":
            rename[n_col] = "n"

        return (
            df.rename(rename)
            .with_columns(
                stderr=pl.Series(stderr),
                prop_with_noise=pl.Series(prop_with_noise),
                stderr_with_noise=pl.Series(stderr_with_noise),
                index=pl.Series(index),
            )
            .explode(["prop_with_noise", "stderr_with_noise", "index"])
        )

    return (generate_data_over_props_vectorized,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Production noise source: PRF-keyed quantile reuse

    The simulation above seeds an RNG by *row position* (`seed=i`). That is the
    wrong source for a pipeline: insert one new geo and every later row shifts,
    re-randomizing everyone. Production needs noise keyed on *content*, not
    position, so that:

    - **One draw per (geo, time, measure)** — spend the privacy budget once.
    - **Revisions reuse it** — when a later `report_time` revises the value (and
      its denominator `n`, hence the Laplace scale `b`), we keep the same
      *quantile* `u` and re-evaluate the inverse CDF at the new `b`. Reusing the
      draw blocks the averaging attack (independent noise per revision could be
      averaged away).
    - **Schema drift is canonical** — a brand-new (geo, time) simply hashes to
      its own independent `u`; existing keys never depend on the set of keys
      present, so they are untouched. Stateless, order-independent, and
      reconstructible from `(raw data, secret_key)` alone.

    Mechanism: `u = HMAC-SHA256(secret_key, "geo|time|measure")` mapped to
    `[0, 1)`, then `noise = laplace_quantile(u, b(n))`. The only per-row,
    non-numpy step is the hash; everything downstream is vectorized. In SQL this
    maps 1:1 onto `pgcrypto`'s `hmac(...)`.

    **The `secret_key` is the entire privacy guarantee** — keep it in a secret
    manager, never log or commit it. Rotating it re-randomizes every key, so
    treat rotation as a new release epoch.
    """)
    return


@app.cell
def _(np, pl):
    # Reference (numpy) implementation of the noise, kept HERE for the
    # simulations only. The production implementation is the pgcrypto SQL in
    # dags/common/pipeline/utils/dp_noise.py (parity frozen by golden vectors
    # in tests/common/test_dp_noise.py); the exact-rational epsilon token and
    # scale are still imported from it so the two can't drift on those.
    import hashlib as _hashlib
    import hmac as _hmac
    import sys
    from pathlib import Path

    _repo_root = Path(__file__).resolve().parent
    if str(_repo_root) not in sys.path:
        sys.path.insert(0, str(_repo_root))

    from dags.common.pipeline.utils.dp_noise import _epsilon_token, count_noise_scale

    def prf_uniform(secret_key, keys):
        # HMAC-SHA256(secret, key) -> u = (first 6 bytes big-endian + 1/2) / 2^48,
        # exact in float64 and never 0 or 1 (the frozen spec; see
        # DIFFERENTIAL_PRIVACY.md appendix F).
        out = np.empty(len(keys), dtype=np.float64)
        for i, k in enumerate(keys):
            digest = _hmac.new(secret_key, k.encode("utf-8"), _hashlib.sha256).digest()
            out[i] = (int.from_bytes(digest[:6], "big") + 0.5) / 2**48
        return out

    def laplace_quantile(u, b):
        # Inverse Laplace CDF (loc 0, scale b); total on the u grid above.
        up = u - 0.5
        return -b * np.sign(up) * np.log1p(-2.0 * np.abs(up))

    def noise_counts_prf(df, *, secret_key, measure, epsilon=1, value_col="value"):
        # Canonical key: identity fields ascending by column name, then
        # measure, then the exact-rational epsilon token, joined by '|'.
        key_cols = sorted(c for c in df.columns if c != value_col)
        eps_tok = _epsilon_token(epsilon)
        keys = [
            "|".join((*row, measure, eps_tok))
            for row in zip(*(df[c].cast(pl.Utf8).to_list() for c in key_cols))
        ]
        u = prf_uniform(secret_key, keys)
        b = count_noise_scale(epsilon)
        return df.with_columns(
            u=pl.Series(u),
            scale=pl.lit(b),
            **{value_col: pl.Series(df[value_col].to_numpy() + laplace_quantile(u, b))},
        )

    return (noise_counts_prf,)


@app.cell
def _(noise_counts_prf, pl):
    # Invariant demo on synthetic data (no private inputs). A throwaway key --
    # the real one lives in a secret manager. The pipeline runs in count space, so
    # `value` is a numerator count and the noise is added to it directly; keep the
    # raw values around for the comparison below.
    _KEY = b"demo-not-a-real-secret"

    _base = pl.DataFrame(
        {
            "geo_value": ["06001", "06003", "36061"],
            "time_value": ["2025-07-01"] * 3,
            "value": [34.0, 1.5, 2500.0],
        }
    )
    _kw = dict(secret_key=_KEY, measure="pct_cough_2_plus", epsilon=4)
    r1 = noise_counts_prf(_base, **_kw)

    # Invariant 1 (schema drift): inserting a new geo leaves existing u / noise
    # bit-identical, and the new geo gets a fresh independent draw.
    _drifted = pl.concat(
        [
            _base,
            pl.DataFrame(
                {"geo_value": ["48201"], "time_value": ["2025-07-01"], "value": [120.0]}
            ),
        ]
    )
    r2 = noise_counts_prf(_drifted, **_kw)
    drift_stable = (r1["u"] == r2.head(3)["u"]).all() and (
        r1["value"] == r2.head(3)["value"]
    ).all()

    # Invariant 2 (revision): revise the count. u is reused and the count spread
    # b=Δ/ε is data-independent, so the *same* noise is added -- revisions are
    # bit-stable (blocking the averaging attack). The shrink-with-n effect now
    # lives in the final divide, not here.
    _revised = _base.with_columns(value=pl.col("value") + 5.0)
    r3 = noise_counts_prf(_revised, **_kw)
    import numpy as _np

    revision_stable = (
        (r1["u"] == r3["u"]).all()
        and (r1["scale"] == r3["scale"]).all()
        and _np.array_equal(
            (r1["value"] - _base["value"]).to_numpy(),
            (r3["value"] - _revised["value"]).to_numpy(),
        )
    )

    invariants = pl.DataFrame(
        {
            "invariant": [
                "schema drift: existing keys unchanged",
                "revision: same u, same scale, same noise",
            ],
            "holds": [bool(drift_stable), bool(revision_stable)],
        }
    )
    invariants
    return


@app.cell
def _(aes, generate_data_over_props, geom_point, geom_violin, ggplot, labs):
    # 1-day (raw) version with higher epsilon
    _days_in_window = 1
    _privacy_level = "person"
    _epsilon = 4

    df = generate_data_over_props(
        days_in_window=_days_in_window,
        privacy_level=_privacy_level,
        epsilon_ref=_epsilon,
        target_props=[p / 10000 for p in (15, 50, 200, 600, 1000)],
    )

    _plot = (
        ggplot(df, aes(x="factor(target_prop)", y="prop_with_noise"))
        + geom_violin(trim=True)
        + geom_point(
            aes(x="factor(target_prop)", y="target_prop"),
            data=df.unique(subset=["target_prop"]),
        )
        + labs(
            x="Target proportion",
            y="Experimental proportion with Laplacian noise",
            title=(
                f"Spread of noisy proportions calculated over a "
                f"{_days_in_window}-day window with {_privacy_level}-level "
                f"privacy; point shows target proportion"
            ),
        )
    )
    _plot
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Compare state-noised vs county-noised -> state for all states
    """)
    return


@app.cell
def _(pl):
    df_county_all = pl.read_csv(
        "sleepcycle_20260603T005828.csv.gz",
        schema_overrides={
            "date": pl.Date,
            "county_geoid": pl.Utf8,
            "county_name": pl.Utf8,
            "user_count": pl.Float64,
            "avg_cough": pl.Float64,
            "pct_cough_2_plus": pl.Float64,
            "avg_median_respiratory_rate": pl.Float64,
            "avg_median_respiratory_rate_deviation": pl.Float64,
        },
    )

    # The sleepcycle data lacks a state column; pull it from the geocorr
    # crosswalk. geocorr has one row per (county, zcta, ...) so dedupe to unique
    # county -> state before joining. `county` is the 5-digit FIPS == county_geoid.
    county_to_state = (
        pl.read_csv(
            "tests/data/full/geomap/geocorr_20251017.csv",
            columns=["state", "county"],
            schema_overrides={"state": pl.Utf8, "county": pl.Utf8},
        )
        .unique()
        .rename({"county": "county_geoid"})
    )
    df_county_all = df_county_all.join(
        county_to_state, on="county_geoid", how="left"
    )
    return (df_county_all,)


@app.cell
def _(df_county_all):
    df_county_all
    return


@app.cell
def _(df_county_all, pl):
    def _wmean(value: str, weight: str = "user_count") -> pl.Expr:
        """Weighted mean ignoring nulls in `value`, matching R's
        weighted.mean(..., na.rm = TRUE)."""
        v = pl.col(value)
        w = pl.col(weight)
        mask = v.is_not_null()
        return (v.filter(mask) * w.filter(mask)).sum() / w.filter(mask).sum()

    # Raw (unnoised) state values
    df_state = (
        df_county_all.group_by(["state", "date"])
        .agg(
            _wmean("avg_cough").alias("avg_cough"),
            _wmean("pct_cough_2_plus").alias("pct_cough_2_plus"),
            _wmean("avg_median_respiratory_rate").alias(
                "avg_median_respiratory_rate"
            ),
            _wmean("avg_median_respiratory_rate_deviation").alias(
                "avg_median_respiratory_rate_deviation"
            ),
            pl.col("user_count").sum().alias("user_count"),
        )
    )
    return (df_state,)


@app.cell
def _(df_state):
    df_state
    return


@app.cell
def _(df_county_all, generate_data_over_props_vectorized, pl):
    _epsilon_ref = 4
    _days_in_window = 1
    _n_geos = 1
    _privacy_level = "person"

    # One row per (geo, time); skip thresholding so we can aggregate to the
    # state level without biasing the state values up.
    _base = df_county_all.select(
        geo_value=pl.col("county_geoid"),
        geo_type=pl.lit("county"),
        state=pl.col("state"),
        time_value=pl.col("date"),
        target_prop=pl.col("pct_cough_2_plus") / 100,
        n=pl.col("user_count"),
    )

    df_county_all_noised_no_threshold = generate_data_over_props_vectorized(
        _base,
        days_in_window=_days_in_window,
        privacy_level=_privacy_level,
        epsilon_ref=_epsilon_ref,
        n_geos=_n_geos,
        threshold=False,
        seed=0,
    )

    df_state_aggregate = (
        df_county_all_noised_no_threshold.group_by(["time_value", "state", "index"])
        .agg(
            (
                (pl.col("target_prop") * pl.col("n")).sum() / pl.col("n").sum()
            ).alias("target_prop_weighted"),
            (
                (pl.col("prop_with_noise") * pl.col("n")).sum() / pl.col("n").sum()
            ).alias("prop_with_noise_weighted"),
        )
    )
    return df_county_all_noised_no_threshold, df_state_aggregate


@app.cell
def _(aes, df_state_aggregate, geom_point, geom_violin, ggplot, labs, pl):
    import datetime

    # drop territories/low-count locations
    df_local = df_state_aggregate.filter(
        (pl.col("time_value") == datetime.date(2025, 7, 1))
        & (pl.col("state").cast(pl.Int64, strict=False) < 60)
    )

    _plot = (
        ggplot(df_local, aes(x="factor(state)", y="prop_with_noise_weighted"))
        + geom_violin(trim=True)
        + geom_point(
            aes(x="factor(state)", y="target_prop_weighted"),
            data=df_local.unique(subset=["state", "target_prop_weighted"]),
        )
        + labs(
            x="Date",
            y="Experimental proportion with Laplacian noise",
            title=(
                "Spread of noisy proportions for states; noise added to county "
                "values and then aggregated (weighted mean)"
            ),
        )
    )
    _plot
    return


@app.cell
def _(
    aes,
    df_county_all_noised_no_threshold,
    geom_boxplot,
    geom_point,
    ggplot,
    labs,
    pl,
):
    import datetime as _dt

    # Plot only california counties (state == "06") for a single date
    _ca = df_county_all_noised_no_threshold.filter(
        (pl.col("time_value") == _dt.date(2025, 7, 1)) & (pl.col("state") == "06")
    )

    _plot = (
        ggplot(_ca, aes(x="factor(geo_value)", y="prop_with_noise"))
        + geom_boxplot(outlier_shape="")
        + geom_point(
            aes(x="factor(geo_value)", y="target_prop"),
            data=_ca.unique(subset=["geo_value", "target_prop"]),
        )
        + labs(
            x="County",
            y="Experimental proportion with Laplacian noise",
            title="",
        )
    )
    _plot
    return


if __name__ == "__main__":
    app.run()
