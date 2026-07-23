"""PRF-keyed Laplace noise for count-space measures.

Dependency-light (polars + numpy + stdlib hashlib/hmac) so it is unit
testable without Airflow or postgres -- this feature is sensitive so it
needs to be easily testable. Shared by delphi_sleepcycle and
delphi_nickel; see `dags/delphi_sleepcycle/docs/DIFFERENTIAL_PRIVACY.md` for
the design rationale (sleepcycle is the reference write-up -- nickel follows
the same invariants with its own `key_cols`/`measure_epsilons`).

The one invariant that matters: noise is keyed on *content*
(`field1|...|fieldN|measure|epsilon`, identity fields ascending by column name),
never on row position. Same key -> same quantile `u` forever, so revisions reuse
the draw (spending the budget once) and a new identity/measure hashes to its own
independent draw without disturbing existing keys (canonical under schema drift).
epsilon is folded into the key on purpose: changing it re-randomizes `u`
automatically (no manual release counter -- see `_epsilon_token`) and it should,
since releasing a dataset with two epsilons but no re-noising would allow exact
de-noising.

DP parameters are time-varying, keyed by (source, source_time): see `DpConfig` /
`resolve_dp_config`. The default is reproducibility (a snapshot's source_time
picks the config in effect then); re-noising a slice of history is the
contingency knob. See docs/DIFFERENTIAL_PRIVACY.md appendix "Time-varying
config and re-noise scope".

`derive_source_secret` centralizes secret-key material: every source shares ONE
master secret env var (`DP_MASTER_SECRET_KEY`) and passes its own non-secret
`source_key` label, from which the effective PRF secret is derived by HMAC. This
makes domain separation structural (two sources can never collide on a PRF key
even if misconfigured) instead of a convention of using different env vars.

`noise_long_table` enforces a fail-loud invariant: every measure present in the
table must be *explicitly* accounted for -- either noised (in `measure_epsilons`)
or on the caller's `passthrough_measures` allowlist. Silence is not an option: a
measure that is neither would otherwise ship published un-noised with no error,
which is exactly the failure this module exists to prevent (e.g. a maintainer
adds a numerator but forgets its DP config).
"""

import hashlib
import hmac
import os
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from fractions import Fraction

import numpy as np
import polars as pl

# Epsilon is an exact rational (see `_epsilon_token`). Configs should pass a
# `Fraction` (e.g. Fraction(1, 3) to split a budget of 1 over 3 measures); ints
# and "nice" float literals (1.0, 0.5, 0.25) are accepted for ergonomics and
# coerced losslessly, but a non-terminating value like 1/3 MUST be a Fraction --
# the float 1/3 has no exact short decimal and is rejected rather than frozen as
# a binary-rounding artifact. See `_as_fraction`.
EpsilonLike = "Fraction | int | float"

# Provenance stamps carried on every output row: they record *which* noising
# produced a row (for debugging / audit). They are deliberately NOT part of the
# key seed, because the events they name already re-randomize `u` on their own
# -- rotating the secret key re-keys the HMAC, and changing the algo changes
# the hash function. Both default here and are overridable per call so a
# time-varying config can stamp the generation in effect.
DEFAULT_KEY_VERSION = "v1"  # secret-key generation label
DEFAULT_ALGO = "hmac-sha256"  # PRF; the only one implemented (see prf_uniform)
# Charset guard: the canonical key joins fields with '|', which is only
# injective if no field can contain '|'. Values that could contain '|' must
# be sanitized upstream (replace with '_'); see docs/DIFFERENTIAL_PRIVACY.md
# appendix "The canonical key is a frozen serialization" (separator collision).
_KEY_SEPARATOR = "|"


@dataclass(frozen=True)
class DpConfig:
    """Time-varying DP parameters for one source, in effect from `valid_from` on.

    Constants-backed stand-in for a future `dp_configs` DB registry keyed by
    (source, source_time) -- the same shape as the existing `crosswalk_versions`
    registry. A source keeps a list of these; `resolve_dp_config` picks the one
    whose `valid_from` is the latest at or before a snapshot's source_time.

    The default path is REPRODUCIBILITY: a snapshot's source_time selects the
    config that was valid then, so re-running old data reproduces old noise.
    Editing (or inserting) a config for a time range is the deliberate
    contingency knob to re-noise just that slice of history. See
    docs/DIFFERENTIAL_PRIVACY.md appendix "Time-varying config and re-noise scope".

    `measure_epsilons` maps a measure slug -> its epsilon.

    `key_epoch` is the source's re-release counter (the trailing number in a
    source key, e.g. "sleepcycle-1"), made time-varying: the caller composes the
    effective source key as f"{base}-{key_epoch}" and derives the PRF secret from
    it, so bumping the epoch on a *new-dated* config re-noises only that slice
    forward, while bumping it on the *earliest* config re-noises all history (the
    stream-compromise response). Unlike an epsilon change it re-randomizes `u`
    without changing the noise scale. Distinct from `key_version`, which is a
    provenance stamp NOT in the seed and so does not re-randomize `u`.
    """

    valid_from: str  # ISO date "YYYY-MM-DD"; applies to snapshots with source_time >= this
    measure_epsilons: "Mapping[str, Fraction | int | float]"  # exact rational preferred; see _as_fraction
    key_version: str = DEFAULT_KEY_VERSION
    algo: str = DEFAULT_ALGO
    key_epoch: int = 1


def resolve_dp_config(configs: Sequence["DpConfig"], source_time: str) -> "DpConfig":
    """Pick the config in effect at `source_time` (latest `valid_from` <= it).

    `source_time` and every `valid_from` are ISO dates ("YYYY-MM-DD"), compared
    lexicographically. Raises if no config is valid yet at `source_time`: a
    snapshot older than the pipeline's first DP config is a misconfiguration, not
    something to silently ship un-noised.
    """
    applicable = [c for c in configs if c.valid_from <= source_time]
    if not applicable:
        earliest = min((c.valid_from for c in configs), default=None)
        raise ValueError(f"no DP config valid at source_time {source_time!r}; earliest starts {earliest!r}")
    return max(applicable, key=lambda c: c.valid_from)


def derive_source_secret(source_key: str, env_var: str = "DP_MASTER_SECRET_KEY") -> bytes:
    """Derive one source's effective PRF secret from the shared master secret.

    `secret = HMAC-SHA256(master_key, source_key)` (digest bytes). There is ONE
    high-entropy master secret for all sources (`DP_MASTER_SECRET_KEY`), which IS
    the entire privacy guarantee; each source supplies its own NON-secret,
    hard-coded `source_key` label (e.g. "sleepcycle-1"). Deriving instead of
    reading a per-pipeline env var makes domain separation *structural*: two
    sources can never share a PRF key even if their configs are wrong, and there
    is exactly one secret to manage in the vault.

    The master is a sketch read from an env var so local dev works; production
    must source it from a secret manager / KMS (Airflow connection or AWS Secrets
    Manager), never log it, never commit it. Guards a minimum length: the PRF
    guarantee is the master's entropy, and a short master would be guessable.

    RELEASE EPOCHS (both re-randomize every `u`). The trailing counter in a
    `source_key` ("sleepcycle-1" -> "sleepcycle-2") is the deliberate, targeted
    re-release knob for ONE source: bumping it changes that source's derived
    secret and re-noises all of its keys, without touching the master or any
    other source. Rotating the master re-randomizes every `u` for EVERY source at
    once. Either is a new release epoch -- treat as a deliberate re-noise.
    """
    if not source_key:
        raise ValueError("source_key must be non-empty")
    master = os.environ.get(env_var)
    if not master:
        raise RuntimeError(f"{env_var} is not set")
    if len(master) < 32:
        raise RuntimeError(f"{env_var} must be at least 32 characters")
    return hmac.new(master.encode("utf-8"), source_key.encode("utf-8"), hashlib.sha256).digest()


def _as_fraction(epsilon: "Fraction | int | float") -> Fraction:
    """Coerce epsilon to an exact, reduced `Fraction`.

    `Fraction`/`int` are exact and used directly. A `float` is coerced via its
    SHORTEST round-tripping decimal (`Fraction(str(x))`), so the common literals
    keep their obvious value -- 1.0 -> 1/1, 0.5 -> 1/2, 0.25 -> 1/4 -- instead of
    the raw binary expansion `Fraction(0.5)` would also give here but `1/3` would
    NOT: the float 1/3 has no short exact decimal, so `str(1/3)` is
    "0.3333333333333333" and this freezes a 16-digit artifact into the key. That
    is a foot-gun (a config author who means 1/3 gets a token distinct from
    Fraction(1, 3) at the ~same scale -> two independent draws, the averaging
    vector), so non-terminating floats must be passed as `Fraction(1, 3)`.
    `Fraction.limit_denominator` here would instead silently ROUND epsilon, which
    is worse -- we want exact or explicit.
    """
    if isinstance(epsilon, Fraction):
        return epsilon
    if isinstance(epsilon, int):
        return Fraction(epsilon)
    # float: shortest round-tripping decimal (repr), so 0.5 -> 1/2, not the exact
    # binary. A non-terminating literal (e.g. 1/3) lands as a 16-digit fraction
    # here; that's a deliberate smell -- pass Fraction(1, 3) instead.
    return Fraction(str(epsilon))


def _epsilon_token(epsilon: "Fraction | int | float") -> str:
    """Stable string form of epsilon for the canonical key: `"p/q"`, reduced.

    epsilon is an EXACT rational rendered as `numerator/denominator` in lowest
    terms (`Fraction` reduces on construction). The token carries TWO invariants,
    both structural to the anti-de-noising design:

    - **Distinct epsilon -> distinct token.** Releasing one count at two scales
      `b=Δ/ε` under the same quantile `u` gives `v1=k+b1*Q(u)`, `v2=k+b2*Q(u)` --
      two linear equations an attacker solves for the true count `k`. Folding an
      injective epsilon label into the key makes a new epsilon hash to an
      independent draw; an exact rational is injective by construction, so 1/3 is
      just "1/3" and `b=1/(1/3)=3` exactly.
    - **Equal epsilon -> equal token.** The mirror failure: if 1/2 and 2/4
      produced different tokens they would reuse the SAME scale under TWO
      independent `u`, and releasing a count under both is the averaging attack
      the whole design blocks. Reduction (gcd) is what collapses them to one
      token, so this is load-bearing, not cosmetic.

    Rendered explicitly as `f"{p}/{q}"` (so 1 -> "1/1", never Fraction's "1"): a
    frozen serialization that does not depend on `Fraction.__str__`. The token
    contains `/`, which is not the key separator `|`, so it needs no escaping.

    NOTE: this token is part of the canonical key, so changing its format
    re-randomizes every `u` -- a release epoch (see the golden-vector freeze in
    test_dp_noise.py).
    """
    frac = _as_fraction(epsilon)
    if frac <= 0:
        raise ValueError(f"epsilon must be > 0, got {epsilon!r}")
    return f"{frac.numerator}/{frac.denominator}"


def canonical_key(fields: Mapping[str, str], measure: str, epsilon: float) -> str:
    """Build the injective canonical key string for one (identity fields, measure, epsilon).

    `fields` maps an identity column name (e.g. "geo_value", "time_value") to its
    row value. They're sorted alphabetically by column name, not in the order the
    caller happened to supply them, so a caller can never accidentally reorder
    columns (or add one) and silently shift an existing key's string. `measure`
    and the epsilon token are always placed after the sorted fields: they aren't
    per-row identity columns (`measure` is a whole-call constant, epsilon a config
    value), and pinning them means today's (geo, time) callers produce the same
    prefix regardless of the field list.

    Format `field1|...|fieldN|measure|epsilon` is a single frozen spec (no
    CANON_VERSION knob -- a format change would coincide with a config change
    anyway). epsilon is folded in so that changing a measure's epsilon
    re-randomizes every `u` automatically (see `_epsilon_token`, which renders it
    as an exact reduced rational "p/q" -- injective across distinct epsilons, so
    no two collapse to one token and reuse `u` at two scales -> exact de-noising,
    and canonical across equal epsilons so 1/2 and 2/4 cannot draw twice at one
    scale). Format drift
    here (separator, date format, FIPS padding, added/removed field) silently
    re-randomizes every `u` and reopens the averaging attack with no error, so
    callers must pass already canonicalized fields (zero-padded FIPS, ISO date)
    and we assert no field contains the separator.

    Note that if we want to rename the measures after they've been released, the
    rename should take place after the noising step, to not alter the previous
    noise.
    """
    eps_token = _epsilon_token(epsilon)
    ordered_values = [v for _, v in sorted(fields.items())]
    for field in (*ordered_values, measure, eps_token):
        if _KEY_SEPARATOR in field:
            raise ValueError(f"field {field!r} contains the reserved separator {_KEY_SEPARATOR!r}")
    return _KEY_SEPARATOR.join((*ordered_values, measure, eps_token))


def prf_uniform(secret_key: bytes, keys: list[str]) -> np.ndarray:
    """Map each canonical key string to a deterministic value uniformly drawn from [0, 1) via
    HMAC-SHA256(secret_key, key).

    Identical keys yield identical draws, distinct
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

    !!!This does not support the case where a single individual can contribute more than one observation to an aggregate value!!!
    !!!This does not support the case where underlying raw data is used to compute multiple aggregate values (e.g. noising 7davs where the 7-day windows overlap)!!!

    Single source of truth for the count-space scale used to DRAW the noise:
    `noise_counts_prf` calls it, and also derives the per-row `noise_var = 2*b^2`
    from it. The post-process CI reads the propagated `noise_var` off the counts
    table (summed across geo-agg, averaged across smoothing) and folds
    `noise_var / n^2` into Wilson, so the CI stays consistent with the noise
    actually added without re-deriving `b`.
    """
    frac = _as_fraction(epsilon)
    if frac <= 0:
        raise ValueError(f"epsilon must be > 0, got {epsilon!r}")
    # How much can the inclusion of a single person maximally change the aggregate value?
    sensitivity = 1
    # Exact rational division, floated only at the end: ε=Fraction(1,3) -> b=3.0.
    return float(Fraction(sensitivity) / frac)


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
    epsilon: "Fraction | int | float" = 1,
    key_version: str = DEFAULT_KEY_VERSION,
    algo: str = DEFAULT_ALGO,
) -> pl.DataFrame:
    """PRF-keyed Laplace noise on one measure's *counts*.

    The pipeline runs in count space: `value_col` already holds the numerator
    count `k` (normalize backed it out as proportion*n, or it is a raw event count),
    so here we simply add Laplace noise to the count and leave it as a count -- the
    divide back to a proportion/percent happens once, at the very end, after
    geo-aggregation and smoothing. Keeping the noised value a count is what lets
    the downstream sums (geo-agg, smoothing) stay exact and linear; the effective
    spread on the eventual proportion only re-emerges when we finally divide.

    One row per unique `key_cols` combination for a single `measure`. Adds `u`
    (the reusable quantile), `scale` (the spread on the count, `b = Δ/ε`, see
    `count_noise_scale`), `noise_var` (the count-space Laplace variance `2*b^2`,
    a per-call constant like `scale`), the metadata stamp columns, and overwrites
    `value_col` with the noised count. No clipping here: a noised count may be
    negative, and clamping it would bias the sums it feeds; non-negativity /
    truncation to the range [0,100] is the job of the final post-process.

    `noise_var` is emitted so downstream sums/means can PROPAGATE the exact noise
    variance instead of recomputing it from `b` and `n`: geo-aggregation SUMs it
    (independent county draws -> variances add), smoothing means it (variance of a
    mean over m present days = sum(var)/m^2), and the final post-process folds the
    propagated value into the Wilson CI as `noise_var / n^2`. This makes the CI
    exact for sums and smoothing (see postprocess_to_percent.sql).

    `key_cols` defaults to `(geo_value, time_value)` but any set of identity
    columns works (see `canonical_key` for why their order here doesn't matter --
    they're joined ascending by column name regardless of `key_cols`' order).

    Caveat for non-count measures (e.g. an unbounded average): its numerator is a
    *sum*, not a count, whose sensitivity is the per-user value range, not the
    Δ this function assumes.

    !!!Only noise measures whose numerator is a genuine count!!!
    """
    if algo != DEFAULT_ALGO:
        raise NotImplementedError(f"algo {algo!r} not implemented; only {DEFAULT_ALGO!r} (add a branch in prf_uniform)")

    col_values = [df[c].cast(pl.Utf8).to_list() for c in key_cols]
    keys = [canonical_key(dict(zip(key_cols, row)), measure, epsilon) for row in zip(*col_values)]
    u = prf_uniform(secret_key, keys)

    count = df[value_col].to_numpy()
    # See count_noise_scale for the sensitivity reasoning behind b = Δ/ε.
    b_count = count_noise_scale(epsilon)

    count_with_noise = count + laplace_quantile(u, b_count)

    return df.with_columns(
        u=pl.Series(u),
        scale=pl.lit(b_count),
        # Count-space Laplace variance 2*b^2, carried so downstream sums/means can
        # propagate the exact noise variance (see docstring).
        noise_var=pl.lit(2.0 * b_count * b_count),
        key_version=pl.lit(key_version),
        algo=pl.lit(algo),
        **{value_col: pl.Series(count_with_noise)},
    )


def noise_long_table(
    df: pl.DataFrame,
    *,
    secret_key: bytes,
    measure_epsilons: "Mapping[str, Fraction | int | float]",
    passthrough_measures: Collection[str],
    measure_col: str = "measure",
    key_version: str = DEFAULT_KEY_VERSION,
    algo: str = DEFAULT_ALGO,
    **shared_kwargs,
) -> pl.DataFrame:
    """Apply `noise_counts_prf` per measure over a long count table.

    `df` is long: one row per (...key_cols..., measure_col), value in count
    space. `measure_epsilons` maps a measure slug -> its epsilon; those measures
    get noised. `passthrough_measures` is the caller's explicit allowlist of
    measures that ship *un-noised* by design (e.g. a denominator measure that
    must ride through unperturbed).

    The invariant is fail-loud: every measure present in the table must be
    explicitly either noised or allowlisted. A measure that is in neither raises
    ValueError naming it -- passing it through silently would publish it
    un-noised (e.g. a maintainer added a numerator but forgot its DP config).
    Silence is not an option.

    Rows are partitioned by measure, noised independently (the measure is in the
    canonical key, so they are already domain-separated), and concatenated back.

    Passthrough (un-noised) rows carry `noise_var = 0.0` EXPLICITLY (not null):
    they are exact, so their contribution to any downstream variance SUM is zero,
    and a null would poison that SUM. The other noise-metadata columns (`u`,
    `scale`, `key_version`, `algo`) stay null on passthrough rows -- they are
    provenance stamps, not summed, so a null there is harmless.

    `measure_epsilons`/`key_version`/`algo` are typically the fields of a
    `DpConfig` resolved for the snapshot's source_time (see `resolve_dp_config`).
    """
    noised = []
    passthrough = []
    unlisted = []
    for (m,), part in df.group_by([measure_col], maintain_order=True):
        if m in measure_epsilons:
            noised.append(
                noise_counts_prf(
                    part,
                    secret_key=secret_key,
                    measure=m,
                    epsilon=measure_epsilons[m],
                    key_version=key_version,
                    algo=algo,
                    **shared_kwargs,
                )
            )
        elif m in passthrough_measures:
            # Un-noised -> exact -> zero variance. Set it explicitly (not via the
            # diagonal-concat null fill) so it survives the downstream SUM.
            passthrough.append(part.with_columns(noise_var=pl.lit(0.0)))
        else:
            unlisted.append(m)

    if unlisted:
        # A measure that is neither noised nor allowlisted would ship un-noised
        # with no error. Refuse: every measure must be an explicit decision.
        raise ValueError(
            f"measures {sorted(unlisted)} are neither in measure_epsilons "
            f"{sorted(measure_epsilons)} nor in passthrough_measures "
            f"{sorted(passthrough_measures)}; add each to one or the other "
            f"(un-noised passthrough must be a deliberate allowlist entry)"
        )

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
