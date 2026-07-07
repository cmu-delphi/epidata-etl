"""PRF-keyed Laplace noise for sleepcycle proportions.

Pure, dependency-light (polars + numpy + stdlib hashlib/hmac) so it is unit
testable without Airflow or postgres -- this is the part of the pipeline we
actually want to pin down with tests. See `DP.md` for the design rationale.

The one invariant that matters: noise is keyed on *content*
(`geo|time|measure`), never on row position. Same key -> same quantile `u`
forever, so revisions reuse the draw (spending the budget once) and a new
geo/time/measure hashes to its own independent draw without disturbing existing
keys (canonical under schema drift).

If/when this moves into Jinja-SQL it maps 1:1 onto `pgcrypto.hmac(...)`; the
canonical key string and the uint64->[0,1) fold are the golden-vector contract
between the two implementations.
"""

import hashlib
import hmac
import os
from collections.abc import Mapping
from typing import NotRequired, TypedDict

import numpy as np
import polars as pl

# Bump these when the corresponding thing changes; every output row is stamped
# with them so old rows stay reproducible after a rotation/algorithm/format
# change (see DP.md "Per-row metadata"). They are part of the released contract.
KEY_VERSION = "v1"
ALGO = "hmac-sha256"
CANON_VERSION = "v1"

# Charset guard: the canonical key joins fields with '|', which is only
# injective if no field can contain '|'. We assert and assume this.
_KEY_SEPARATOR = "|"


def get_secret_key() -> bytes:
    """Fetch the PRF secret key. The secret_key IS the entire privacy guarantee.

    Sketch: reads an env var so local dev works. Production must source this from
    a secret manager / KMS (Airflow connection or AWS Secrets Manager), never log
    it, never commit it. Rotating it re-randomizes every key -> treat as a new
    release epoch. See feedback: never read secrets files.
    """
    key = os.environ.get("SLEEPCYCLE_DP_SECRET_KEY")
    if not key:
        raise RuntimeError("SLEEPCYCLE_DP_SECRET_KEY is not set")
    return key.encode("utf-8")


def canonical_key(geo: str, time: str, measure: str) -> str:
    """Build the injective canonical key string for one (geo, time, measure).

    Format `geo|time|measure` is frozen as `CANON_VERSION`. Format drift here
    (separator, date format, FIPS padding) silently re-randomizes every `u` and
    reopens the averaging attack with no error, so callers must pass already
    canonicalized fields (zero-padded FIPS, ISO date) and we assert no field
    smuggles in the separator.
    """
    for field in (geo, time, measure):
        if _KEY_SEPARATOR in field:
            raise ValueError(f"field {field!r} contains the reserved separator {_KEY_SEPARATOR!r}")
    return _KEY_SEPARATOR.join((geo, time, measure))


def prf_uniform(secret_key: bytes, keys: list[str]) -> np.ndarray:
    """Map each canonical key string to a deterministic uniform in [0, 1) via
    HMAC-SHA256(secret_key, key).

    The only randomness source: identical keys yield identical draws, distinct
    keys are independent, and the result never depends on row order or which
    other keys are present. The per-key hash is the one non-vectorized step (once
    per (geo, time, measure), not per draw) and is the direct analogue of
    `pgcrypto.hmac()`.
    """
    out = np.empty(len(keys), dtype=np.uint64)
    for i, k in enumerate(keys):
        digest = hmac.new(secret_key, k.encode("utf-8"), hashlib.sha256).digest()
        # Top 8 bytes -> uint64; float64's 53-bit mantissa drops the low bits,
        # immaterial for a noise quantile.
        out[i] = int.from_bytes(digest[:8], "big")
    return out / np.float64(2**64)


class DPNoiseParams(TypedDict):
    """Per-measure DP params; mirrors the keyword args of `count_noise_scale`
    (omitted keys fall back to its defaults)."""

    epsilon_ref: float
    privacy_level: NotRequired[str]
    days_in_window: NotRequired[int]
    n_geos: NotRequired[int]


# TODO: Remove this?
def count_noise_scale(
    *,
    epsilon_ref: float,
    days_in_window: int = 1,
    privacy_level: str = "person",
    n_geos: int = 1,
) -> float:
    """Laplace spread on the count, `b = Δ/ε`, for one measure's DP params.

    Single source of truth for the scale: `noise_counts_prf` uses it to draw the
    noise, and the post-process stderr uses it for the noise-variance term
    (`2 b^2 / n^2` on the proportion) -- the two must never drift apart.
    """
    epsilon = epsilon_ref / (days_in_window * n_geos)
    # Sensitivity of the count (numerator): one event changes it by 1; one person
    # by at most `days_in_window` days.
    if privacy_level == "person":
        count_sensitivity = float(days_in_window)
    elif privacy_level == "event":
        count_sensitivity = 1.0
    else:
        raise ValueError(f"unknown privacy_level: {privacy_level!r}")
    return count_sensitivity / epsilon


# TODO: See if this is just in sklearn?
def laplace_quantile(u: np.ndarray, b: "np.ndarray | float") -> np.ndarray:
    """Inverse Laplace CDF (loc 0, scale `b`), vectorized.

    Evaluating a *fixed* `u` at a revised `b` is the "reuse the draw, adjust for
    the new scale" step: `u` is the percentile, `b` flexes with the revised
    denominator. Clip keeps the tails finite if a digest lands at exactly 0/1.
    """
    u = np.clip(u, 1e-12, 1.0 - 1e-12)
    up = u - 0.5
    return -b * np.sign(up) * np.log1p(-2.0 * np.abs(up))


def noise_counts_prf(
    df: pl.DataFrame,
    *,
    secret_key: bytes,
    measure: str,
    geo_col: str = "geo_value",
    time_col: str = "time_value",
    value_col: str = "value",
    days_in_window: int = 1,
    privacy_level: str = "person",
    epsilon_ref: float = 1.0,
    n_geos: int = 1,
) -> pl.DataFrame:
    """PRF-keyed Laplace noise on one measure's county-level *counts*.

    The pipeline runs in count space: `value_col` already holds the numerator
    count `k` (normalize backed it out as proportion*n), so here we simply add
    Laplace noise to the count and leave it a count -- the divide back to a
    proportion/percent happens once, at the very end, after geo-aggregation and
    smoothing. A count has L1 sensitivity Δ per contributing unit (one event
    flips it by 1; one person by at most `days_in_window` over the window), so
    the Laplace spread is `b = Δ / ε`, independent of the denominator `n`. Keeping
    the noised value a count is what lets the downstream sums (geo-agg, smoothing)
    stay exact and linear; the effective spread on the eventual proportion,
    `Δ/(ε·n_effective)`, only re-emerges when we finally divide.

    One row per (geo, time) for a single `measure`. Adds `u` (the reusable
    quantile), `scale` (the spread on the count, `b = Δ/ε`), the metadata stamp
    columns, and overwrites `value_col` with the noised count. No clipping here:
    a noised count may be negative, and clamping it would bias the sums it feeds;
    non-negativity / [0,100] truncation is the job of the final post-process.

    Caveat for non-count measures (e.g. avg_cough is an average): its numerator is
    a *sum*, not a count, whose sensitivity is the per-user value range, not 1, so
    the Δ reasoning here does not hold. Only noise measures whose numerator is a
    genuine count (e.g. pct_cough_2_plus). Wired up generically; flagged on purpose.
    """
    keys = [
        canonical_key(g, t, measure)
        for g, t in zip(
            df[geo_col].cast(pl.Utf8).to_list(),
            df[time_col].cast(pl.Utf8).to_list(),
        )
    ]
    u = prf_uniform(secret_key, keys)

    count = df[value_col].to_numpy()
    b_count = count_noise_scale(
        epsilon_ref=epsilon_ref,
        days_in_window=days_in_window,
        privacy_level=privacy_level,
        n_geos=n_geos,
    )

    count_with_noise = count + laplace_quantile(u, b_count)

    return df.with_columns(
        u=pl.Series(u),
        scale=pl.lit(b_count),
        key_version=pl.lit(KEY_VERSION),
        algo=pl.lit(ALGO),
        canon_version=pl.lit(CANON_VERSION),
        **{value_col: pl.Series(count_with_noise)},
    )


def noise_long_table(
    df: pl.DataFrame,
    *,
    secret_key: bytes,
    measure_params: Mapping[str, DPNoiseParams],
    measure_col: str = "measure",
    **shared_kwargs,
) -> pl.DataFrame:
    """Apply `noise_counts_prf` per measure over a long count table.

    `df` is long: one row per (geo, time, measure), value in count space.
    `measure_params` maps a measure slug -> per-measure overrides (epsilon_ref,
    privacy_level, days_in_window, ...). Measures absent from `measure_params`
    pass through untouched (no noise, no budget spent) -- this is how the
    denominator measure (user_count) rides through unperturbed. Rows are
    partitioned by measure, noised independently (the measure is in the canonical
    key, so they are already domain-separated), and concatenated back.
    """
    noised = []
    passthrough = []
    for (m,), part in df.group_by([measure_col], maintain_order=True):
        if m in measure_params:
            noised.append(
                noise_counts_prf(
                    part,
                    secret_key=secret_key,
                    measure=m,
                    **{**shared_kwargs, **measure_params[m]},
                )
            )
        else:
            passthrough.append(part)

    if not noised:
        return df
    out = pl.concat(noised, how="vertical")
    if passthrough:
        # Align columns: passthrough rows lack the noise metadata; fill with null.
        out = pl.concat([out, *passthrough], how="diagonal")
    return out
