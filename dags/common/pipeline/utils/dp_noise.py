"""PRF-keyed Laplace noise for count-space measures.

Pure, dependency-light (polars + numpy + stdlib hashlib/hmac) so it is unit
testable without Airflow or postgres -- this is the part of the pipeline we
actually want to pin down with tests. Shared by delphi_sleepcycle and
delphi_nickel; see `dags/delphi_sleepcycle/docs/DIFFERENTIAL_PRIVACY.md` for
the design rationale (sleepcycle is the reference write-up -- nickel follows
the same invariants with its own `key_cols`/`measure_epsilons`).

The one invariant that matters: noise is keyed on *content*
(`field1|...|fieldN|measure|release`, identity fields ascending by column name),
never on row position. Same key -> same quantile `u` forever, so revisions reuse
the draw (spending the budget once) and a new identity/measure hashes to its own
independent draw without disturbing existing keys (canonical under schema drift).

`get_secret_key` centralizes secret-key retrieval; callers pass their own env
var name (different pipelines must use different keys), so the fetch/validate
logic isn't duplicated per pipeline.
"""

import hashlib
import hmac
import os
from collections.abc import Mapping, Sequence

import numpy as np
import polars as pl

# Bump these when the corresponding thing changes; every output row is stamped
# with them so old rows stay reproducible after a rotation/algorithm/format
# change (see docs/DIFFERENTIAL_PRIVACY.md "Per-row metadata"). They are part of the released contract.
KEY_VERSION = "v1"
ALGO = "hmac-sha256"
CANON_VERSION = "v1"
# Release epoch. Part of the canonical key, so bumping it re-randomizes every
# `u` -- a fresh privacy budget for everything. Bump this to re-release; in
# particular, changing a measure's epsilon REQUIRES a bump: reusing `u` at two
# scales lets an attacker solve the two releases for the exact count.
# (Alternative epochs -- key rotation -- also work; this is the default knob.)
RELEASE_NUM = 1

# Charset guard: the canonical key joins fields with '|', which is only
# injective if no field can contain '|'. We assert and assume this.
_KEY_SEPARATOR = "|"


def get_secret_key(env_var: str) -> bytes:
    """Fetch the PRF secret key from `env_var`. The secret_key IS the entire
    privacy guarantee.

    Centralized here rather than duplicated per pipeline -- the fetch/validate
    logic is identical, only the env var name differs (each pipeline must use
    its own key). Sketch: reads an env var so local dev works. Production must
    source this from a secret manager / KMS (Airflow connection or AWS Secrets
    Manager), never log it, never commit it. Rotating it re-randomizes every
    key -> treat as a new release epoch. See feedback: never read secrets files.

    Guards a minimum length: the PRF guarantee is the key's entropy, and a
    short key (e.g. a fat-fingered env var) would silently be guessable.
    """
    key = os.environ.get(env_var)
    if not key:
        raise RuntimeError(f"{env_var} is not set")
    if len(key) < 32:
        raise RuntimeError(f"{env_var} must be at least 32 characters")
    return key.encode("utf-8")


def canonical_key(fields: Mapping[str, str], measure: str, release: str = str(RELEASE_NUM)) -> str:
    """Build the injective canonical key string for one (identity fields, measure, release).

    `fields` maps an identity column name (e.g. "geo_value", "time_value") to its
    row value. They're joined ascending by column name -- not by the order the
    caller happened to supply -- so a caller can never accidentally reorder
    columns (or add one) and silently shift an existing key's string. `measure`
    and `release` are pinned after the sorted fields rather than folded into the
    same sort: they aren't per-row identity columns (measure is a whole-call
    constant, release is a version epoch), and pinning them means today's
    (geo, time) callers produce the exact same string as before this generalized
    to an arbitrary field list -- no `CANON_VERSION` bump for the existing case.

    Format `field1|...|fieldN|measure|release` is frozen as `CANON_VERSION`. Format
    drift here (separator, date format, FIPS padding, added/removed field)
    silently re-randomizes every `u` and reopens the averaging attack with no
    error, so callers must pass already canonicalized fields (zero-padded FIPS,
    ISO date) and we assert no field smuggles in the separator.
    """
    ordered_values = [v for _, v in sorted(fields.items())]
    for field in (*ordered_values, measure, release):
        if _KEY_SEPARATOR in field:
            raise ValueError(f"field {field!r} contains the reserved separator {_KEY_SEPARATOR!r}")
    return _KEY_SEPARATOR.join((*ordered_values, measure, release))


def prf_uniform(secret_key: bytes, keys: list[str]) -> np.ndarray:
    """Map each canonical key string to a deterministic uniform in [0, 1) via
    HMAC-SHA256(secret_key, key).

    The only randomness source: identical keys yield identical draws, distinct
    keys are independent, and the result never depends on row order or which
    other keys are present. The per-key hash is the one non-vectorized step (once
    per (identity fields, measure), not per draw) and is the direct analogue of
    `pgcrypto.hmac()`.
    """
    out = np.empty(len(keys), dtype=np.uint64)
    for i, k in enumerate(keys):
        digest = hmac.new(secret_key, k.encode("utf-8"), hashlib.sha256).digest()
        # Top 8 bytes -> uint64; float64's 53-bit mantissa drops the low bits,
        # immaterial for a noise quantile.
        out[i] = int.from_bytes(digest[:8], "big")
    return out / np.float64(2**64)


def count_noise_scale(epsilon: float) -> float:
    """Laplace spread on the count, `b = Δ/ε` with Δ=1 (one person contributes at
    most one user-day per daily (geo, day) count).

    Single source of truth for the scale: `noise_counts_prf` uses it to draw the
    noise, and each pipeline's post-process stderr step uses it for the
    noise-variance term -- routing both through this function keeps them
    consistent.
    """
    if epsilon <= 0:
        raise ValueError(f"epsilon must be > 0, got {epsilon!r}")
    return 1.0 / epsilon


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
    key_cols: Sequence[str] = ("geo_value", "time_value"),
    value_col: str = "value",
    epsilon: float = 1.0,
) -> pl.DataFrame:
    """PRF-keyed Laplace noise on one measure's *counts*.

    The pipeline runs in count space: `value_col` already holds the numerator
    count `k` (normalize backed it out as proportion*n, or is a raw event count),
    so here we simply add Laplace noise to the count and leave it a count -- the
    divide back to a proportion/percent happens once, at the very end, after
    geo-aggregation and smoothing. Keeping the noised value a count is what lets
    the downstream sums (geo-agg, smoothing) stay exact and linear; the effective
    spread on the eventual proportion only re-emerges when we finally divide.

    One row per unique `key_cols` combination for a single `measure`. Adds `u`
    (the reusable quantile), `scale` (the spread on the count, `b = Δ/ε`, see
    `count_noise_scale`), the metadata stamp columns, and overwrites `value_col`
    with the noised count. No clipping here: a noised count may be negative, and
    clamping it would bias the sums it feeds; non-negativity / [0,100] truncation
    is the job of the final post-process.

    `key_cols` defaults to `(geo_value, time_value)` but any set of identity
    columns works (see `canonical_key` for why their order here doesn't matter --
    they're joined ascending by column name regardless of `key_cols`' order).

    Caveat for non-count measures (e.g. an unbounded average): its numerator is a
    *sum*, not a count, whose sensitivity is the per-user value range, not the
    Δ this function assumes. Only noise measures whose numerator is a genuine
    count. Wired up generically; flagged on purpose.
    """
    col_values = [df[c].cast(pl.Utf8).to_list() for c in key_cols]
    keys = [canonical_key(dict(zip(key_cols, row)), measure) for row in zip(*col_values)]
    u = prf_uniform(secret_key, keys)

    count = df[value_col].to_numpy()
    # See count_noise_scale for the sensitivity reasoning behind b = Δ/ε.
    b_count = count_noise_scale(epsilon)

    count_with_noise = count + laplace_quantile(u, b_count)

    return df.with_columns(
        u=pl.Series(u),
        scale=pl.lit(b_count),
        key_version=pl.lit(KEY_VERSION),
        algo=pl.lit(ALGO),
        canon_version=pl.lit(CANON_VERSION),
        release_num=pl.lit(str(RELEASE_NUM)),
        **{value_col: pl.Series(count_with_noise)},
    )


def noise_long_table(
    df: pl.DataFrame,
    *,
    secret_key: bytes,
    measure_epsilons: Mapping[str, float],
    measure_col: str = "measure",
    **shared_kwargs,
) -> pl.DataFrame:
    """Apply `noise_counts_prf` per measure over a long count table.

    `df` is long: one row per (...key_cols..., measure_col), value in count
    space. `measure_epsilons` maps a measure slug -> its epsilon. Measures
    absent pass through untouched (no noise, no budget spent) -- this is how a
    denominator measure rides through unperturbed. Rows are partitioned by
    measure, noised independently (the measure is in the canonical key, so
    they are already domain-separated), and concatenated back.
    """
    noised = []
    passthrough = []
    for (m,), part in df.group_by([measure_col], maintain_order=True):
        if m in measure_epsilons:
            noised.append(
                noise_counts_prf(
                    part,
                    secret_key=secret_key,
                    measure=m,
                    epsilon=measure_epsilons[m],
                    **shared_kwargs,
                )
            )
        else:
            passthrough.append(part)

    if not noised:
        # None of the configured measures matched -> the release would go out
        # completely un-noised with no error. That's the exact failure mode
        # this function exists to prevent, so refuse instead of passing through.
        present = df[measure_col].unique().to_list()
        raise ValueError(
            f"none of the configured measures {sorted(measure_epsilons)} were found in the "
            f"table; measures present: {sorted(present)}"
        )
    out = pl.concat(noised, how="vertical")
    if passthrough:
        # Align columns: passthrough rows lack the noise metadata; fill with null.
        out = pl.concat([out, *passthrough], how="diagonal")
    return out
