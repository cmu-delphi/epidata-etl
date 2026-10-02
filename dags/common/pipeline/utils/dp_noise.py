"""PRF-keyed Laplace noise for count-space measures, run in-database via pgcrypto.

The noise builders return psycopg2-parameterized (sql, params) pairs (not Jinja)
so `secret_key` is only ever a bind parameter -- never in SQL text, never
logged. Identifiers (table/column names) are interpolated directly,
caller-controlled like the rest of include/sql. Requires pgcrypto on the
pipeline database (migration 0005).

The one invariant that matters: noise is keyed on *content*
(`field1|...|fieldN|measure|epsilon`, identity fields ascending by column
name), never on row position. Same key -> same quantile `u` forever, so
revisions reuse the draw (spending the budget once); changing epsilon
re-randomizes `u` automatically because the epsilon token is part of the key
(releasing one count at two scales under one `u` would allow exact de-noising).
The full design, serialization contract, and re-noise semantics live in
docs/DIFFERENTIAL_PRIVACY.md; the wire format is frozen by golden vectors in
test_dp_noise.py, cross-checked against an independent hand implementation of
the spec.

DP parameters are time-varying, keyed by (source, source_time): see `DpConfig`
/ `resolve_dp_config`. Secrets: every source derives its PRF key from ONE
master secret via `derive_source_secret`, so domain separation is structural.

`noise_long_table` + `raise_on_invalid_measures` enforce a fail-loud
invariant: every measure present must be *explicitly* noised (in
`measure_epsilons`) or allowlisted (`passthrough_measures`) -- a measure that
is neither would otherwise ship published un-noised with no error.
"""

import hashlib
import hmac
import os
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from fractions import Fraction

# Epsilon is an exact rational (see `_epsilon_token`). Configs should pass a
# `Fraction` (e.g. Fraction(1, 3) to split a budget of 1 over 3 measures); ints
# and "nice" float literals (1.0, 0.5, 0.25) are accepted for ergonomics and
# coerced losslessly, but a non-terminating value like 1/3 MUST be a Fraction --
# see `_as_fraction`.
EpsilonLike = "Fraction | int | float"

# Provenance stamps carried on every output row: they record *which* noising
# produced a row (for debugging / audit). They are deliberately NOT part of the
# key seed -- the events they name already re-randomize `u` on their own
# (rotating the secret re-keys the HMAC; changing the algo changes the hash).
DEFAULT_KEY_VERSION = "v1"  # secret-key generation label
DEFAULT_ALGO = "hmac-sha256"  # PRF; the only one implemented
# Charset guard: the canonical key joins fields with '|', which is only
# injective if no field can contain '|' (see `raise_on_invalid_measures`).
_KEY_SEPARATOR = "|"

# Suffix for the variance pseudo-measure `noise_long_table` emits next to each
# noised measure. It is a PLAIN measure row (same time/geo keys as its
# numerator), so geomap and smoothing carry it with no special-casing; only the
# consuming post-process knows what it means. Never published -- post-process
# inserts an explicit signal list.
NOISE_VAR_SUFFIX = "_noise_var"


# --- time-varying config and secrets ----------------------------------------


@dataclass(frozen=True)
class DpConfig:
    """Time-varying DP parameters for one source, in effect from `valid_from` on.

    Constants-backed stand-in for a future (source, source_time)-keyed
    `dp_configs` registry. The default path is REPRODUCIBILITY: a snapshot's
    source_time selects the config that was valid then, so re-running old data
    reproduces old noise; adding/editing a config for a time range is the
    deliberate re-noise knob (docs/DIFFERENTIAL_PRIVACY.md appendix B).

    `measure_epsilons` maps a measure slug -> its epsilon. `key_epoch` is the
    source's re-release counter, composed into the source key
    (f"{base}-{key_epoch}") -- bumping it re-randomizes `u` without changing
    the noise scale (appendix A). `key_version` is a provenance stamp NOT in
    the seed, so it does not re-randomize.
    """

    valid_from: str  # ISO date "YYYY-MM-DD"; applies to snapshots with source_time >= this
    measure_epsilons: "Mapping[str, Fraction | int | float]"  # exact rational preferred; see _as_fraction
    key_version: str = DEFAULT_KEY_VERSION
    algo: str = DEFAULT_ALGO
    key_epoch: int = 1


def resolve_dp_config(configs: Sequence["DpConfig"], source_time: str) -> "DpConfig":
    """Pick the config in effect at `source_time` (latest `valid_from` <= it).

    ISO dates, compared lexicographically. Raises if no config is valid yet: a
    snapshot older than the pipeline's first DP config is a misconfiguration,
    not something to silently ship un-noised.
    """
    applicable = [c for c in configs if c.valid_from <= source_time]
    if not applicable:
        earliest = min((c.valid_from for c in configs), default=None)
        raise ValueError(f"no DP config valid at source_time {source_time!r}; earliest starts {earliest!r}")
    return max(applicable, key=lambda c: c.valid_from)


def derive_source_secret(source_key: str, env_var: str = "DP_MASTER_SECRET_KEY") -> bytes:
    """Derive one source's effective PRF secret from the shared master secret:
    `HMAC-SHA256(master_key, source_key)`.

    ONE high-entropy master secret serves all sources and IS the entire privacy
    guarantee; each source supplies a non-secret `source_key` label (e.g.
    "sleepcycle-1"). Deriving makes domain separation *structural* -- two
    sources can never share a PRF key even if misconfigured. Bumping the
    trailing counter in a source_key re-noises that one source; rotating the
    master re-noises every source (both are release epochs -- appendix A).

    Production must source the master from a secret manager, never log it,
    never commit it; the length guard keeps a guessable master out.
    """
    if not source_key:
        raise ValueError("source_key must be non-empty")
    master = os.environ.get(env_var)
    if not master:
        raise RuntimeError(f"{env_var} is not set")
    if len(master) < 32:
        raise RuntimeError(f"{env_var} must be at least 32 characters")
    return hmac.new(master.encode("utf-8"), source_key.encode("utf-8"), hashlib.sha256).digest()


# --- epsilon handling --------------------------------------------------------


def _as_fraction(epsilon: "Fraction | int | float") -> Fraction:
    """Coerce epsilon to an exact, reduced `Fraction`.

    `Fraction`/`int` pass through exactly. A `float` is coerced via its
    shortest round-tripping decimal (`Fraction(str(x))`), so 1.0 -> 1/1,
    0.5 -> 1/2 -- but the float 1/3 would freeze a 16-digit artifact into the
    key, so non-terminating values must be passed as `Fraction(1, 3)`.
    """
    if isinstance(epsilon, Fraction):
        return epsilon
    if isinstance(epsilon, int):
        return Fraction(epsilon)
    return Fraction(str(epsilon))


def _epsilon_token(epsilon: "Fraction | int | float") -> str:
    """Stable string form of epsilon for the canonical key: `"p/q"`, reduced.

    Two load-bearing invariants (docs/DIFFERENTIAL_PRIVACY.md appendix C):
    distinct epsilon -> distinct token (a repeated `u` at two scales can be
    solved for the true count), and equal epsilon -> equal token (1/2 and 2/4
    must not draw twice at one scale -- the averaging attack). Rendered
    explicitly as `f"{p}/{q}"` (1 -> "1/1"), a frozen serialization; changing
    the format re-randomizes every `u` (see the golden vectors in
    test_dp_noise.py).
    """
    frac = _as_fraction(epsilon)
    if frac <= 0:
        raise ValueError(f"epsilon must be > 0, got {epsilon!r}")
    return f"{frac.numerator}/{frac.denominator}"


def count_noise_scale(epsilon: float) -> float:
    """Laplace spread on the count, `b = Δ/ε` with Δ=1 (one person contributes
    at most one user-day per daily (geo, day) count).

    !!!Does not support one individual contributing multiple observations to an
    aggregate, or raw data reused across overlapping aggregates (e.g. noising
    7davs whose windows overlap)!!!

    Single source of truth for the count-space scale: `noise_counts_prf` binds
    it (and `noise_var = 2*b^2` derived from it, which `noise_long_table` emits
    as a `<measure>_noise_var` measure row), and the post-process CI folds the
    propagated variance / n^2 into Wilson, staying consistent with the noise
    actually added.
    """
    frac = _as_fraction(epsilon)
    if frac <= 0:
        raise ValueError(f"epsilon must be > 0, got {epsilon!r}")
    sensitivity = 1
    # Exact rational division, floated only at the end: ε=Fraction(1,3) -> b=3.0.
    return float(Fraction(sensitivity) / frac)


# --- the noise SQL -----------------------------------------------------------

# HMAC digest -> uniform u, the frozen spec: u = (k + 1/2) / 2^48 where k is
# the first 6 digest bytes as a big-endian integer. Every step is exact in
# float64 (a 48-bit integer needs no rounding, +0.5 is exact, /2^48 is exact),
# so the spec is reproducible bit-for-bit in any language. The half offset
# keeps u on a symmetric grid that can never touch 0 or 1 (min 2^-49,
# max 1 - 2^-49), so the Laplace quantile below needs no clipping. `d` is the
# digest column (bytea); 6 bytes can't reach bigint's sign bit.
_U_FOLD = "( ('x' || encode(substring(d from 1 for 6), 'hex'))::bit(48)::bigint::double precision + 0.5 ) / 281474976710656"  # 2^48

# Inverse Laplace CDF at quantile u, scale b: -b * sign(up) * log(1 - 2|up|).
# On the u grid above, 1 - 2|u - 1/2| is exact (an integer / 2^48) and never
# zero, so the expression is total with no clip.
_NOISE = "( -b * sign(u - 0.5e0) * ln(1e0 - 2e0 * abs(u - 0.5e0)) )"


def _key_sql(key_cols: Sequence[str], measure_sql: str, eps_tok_sql: str) -> str:
    """Canonical key string: identity fields ascending by column name, then
    measure, then epsilon token -- a frozen serialization
    (docs/DIFFERENTIAL_PRIVACY.md appendix C). The no-'|'-in-fields guard is
    enforced by `raise_on_invalid_measures`."""
    sep = f" || '{_KEY_SEPARATOR}' || "
    fields = sep.join(f"{c}::text" for c in sorted(key_cols))
    return f"{fields}{sep}{measure_sql}{sep}{eps_tok_sql}"


def _key_expr(key_cols: Sequence[str], measure_param: str, eps_tok_param: str) -> str:
    """`_key_sql` for one measure's rows, with measure and epsilon token as bind parameters."""
    return _key_sql(key_cols, f"%({measure_param})s", f"%({eps_tok_param})s")


def noise_counts_prf(
    from_table: str,
    *,
    secret_key: bytes,
    measure: str,
    key_cols: Sequence[str] = ("geo_value", "time_value"),
    value_col: str = "value",
    epsilon: "Fraction | int | float" = 1,
    key_version: str = DEFAULT_KEY_VERSION,
    algo: str = DEFAULT_ALGO,
    measure_col: str | None = None,
    param_suffix: str = "",
) -> tuple[str, dict]:
    """Build (sql, params) for PRF-keyed Laplace noise on one measure's counts.

    A SELECT yielding `key_cols`, the noised count `value_col`, the raw
    quantile `u`, `scale` (b = Δ/ε), `noise_var` (2*b^2), and the provenance
    stamps. Execute with a DB-API cursor: `cur.execute(sql, params)`.

    If `measure_col` is given, rows are filtered to `measure_col = measure` and
    the column is carried through (for long tables; `noise_long_table` uses
    this per branch, with `param_suffix` keeping bind names unique).
    """
    if algo != DEFAULT_ALGO:
        raise NotImplementedError(f"algo {algo!r} not implemented; only {DEFAULT_ALGO!r}")
    s = param_suffix
    b = count_noise_scale(epsilon)
    key = _key_expr(key_cols, f"measure{s}", f"eps_tok{s}")
    out_cols = ", ".join(key_cols if measure_col is None else (*key_cols, measure_col))
    where = "TRUE" if measure_col is None else f"{measure_col} = %(measure{s})s"

    sql = f"""
SELECT {out_cols},
       ({value_col} + {_NOISE}) AS {value_col},
       u,
       b AS scale,
       %(noise_var{s})s::double precision AS noise_var,
       %(key_version)s::text AS key_version,
       %(algo)s::text AS algo
FROM (
    SELECT {out_cols}, {value_col}, {_U_FOLD} AS u, %(b{s})s::double precision AS b
    FROM (
        SELECT {out_cols}, {value_col},
               hmac(convert_to({key}, 'UTF8'), %(secret_key)s, 'sha256') AS d
        FROM {from_table}
        WHERE {where}
    ) hashed
) folded
"""
    params = {
        f"measure{s}": measure,
        f"eps_tok{s}": _epsilon_token(epsilon),
        f"b{s}": b,
        f"noise_var{s}": 2.0 * b * b,
        "secret_key": secret_key,
        "key_version": key_version,
        "algo": algo,
    }
    return sql, params


def noise_long_table(
    from_table: str,
    *,
    secret_key: bytes,
    measure_epsilons: "Mapping[str, Fraction | int | float]",
    passthrough_measures: Collection[str],
    measure_col: str = "measure",
    key_cols: Sequence[str] = ("geo_value", "time_value"),
    value_col: str = "value",
    key_version: str = DEFAULT_KEY_VERSION,
    algo: str = DEFAULT_ALGO,
) -> tuple[str, dict]:
    """Build (sql, params) noising a long count table per measure.

    Output columns: `key_cols`, `measure_col`, `value_col`, `u`, `scale`,
    `key_version`, `algo`.

    One UNION ALL branch per measure in `measure_epsilons`, plus one for the
    `passthrough_measures` allowlist (un-noised value, null stamps). Measures
    in neither set are simply absent from the output; run
    `raise_on_invalid_measures` first to make that loud instead of silent.

    Each noised measure also gets a `<measure>_noise_var` measure row
    carrying its count-space variance `2b^2` on the same (key_cols) rows -- the
    variance travels as a plain measure so every linear downstream step (geomap
    SUM, smoothing) propagates it with no DP-specific plumbing. Passthrough
    measures get no variance rows; the consumer LEFT JOINs and coalesces to 0.
    """
    branches = []
    params: dict = {}
    row_cols = ", ".join([*key_cols, measure_col, value_col, "u", "scale", "key_version", "algo"])
    for i, (m, eps) in enumerate(sorted(measure_epsilons.items())):
        sql_m, params_m = noise_counts_prf(
            from_table,
            secret_key=secret_key,
            measure=m,
            key_cols=key_cols,
            value_col=value_col,
            epsilon=eps,
            key_version=key_version,
            algo=algo,
            measure_col=measure_col,
            param_suffix=f"_{i}",
        )
        # noise_counts_prf also reports `noise_var` per row; project it away
        # here -- the variance rides as its own measure row instead.
        branches.append(f"SELECT {row_cols} FROM ({sql_m}) noised_{i}")
        branches.append(f"""
SELECT {", ".join(key_cols)}, {measure_col} || '{NOISE_VAR_SUFFIX}' AS {measure_col},
       %(noise_var_{i})s::double precision AS {value_col},
       NULL::double precision AS u,
       NULL::double precision AS scale,
       %(key_version)s::text AS key_version,
       %(algo)s::text AS algo
FROM {from_table}
WHERE {measure_col} = %(measure_{i})s
""")
        params.update(params_m)

    if passthrough_measures:
        branches.append(f"""
SELECT {", ".join(key_cols)}, {measure_col},
       {value_col},
       NULL::double precision AS u,
       NULL::double precision AS scale,
       NULL::text AS key_version,
       NULL::text AS algo
FROM {from_table}
WHERE {measure_col} = ANY(%(passthrough)s)
""")
        params["passthrough"] = sorted(passthrough_measures)

    if not branches:
        raise ValueError("measure_epsilons and passthrough_measures are both empty")
    return "\nUNION ALL\n".join(branches), params


def noise_measure_rows(
    from_table: str,
    *,
    secret_key: bytes,
    measure_epsilons: "Mapping[str, Fraction | int | float]",
    passthrough_measures: Collection[str],
    select_cols: Sequence[str],
    measure_col: str = "measure",
    key_cols: Sequence[str] = ("geo_value", "time_value"),
    value_col: str = "value",
    noise_var_col: str = "noise_var",
    algo: str = DEFAULT_ALGO,
) -> tuple[str, dict]:
    """Build (sql, params) noising a long count table in one pass, keeping its other columns.

    The noise is the same as `noise_long_table`'s: the same canonical key, fold,
    and Laplace term, so each row gets the same `u` and noised value. The
    difference is the output shape. Each row keeps `select_cols` unchanged
    and carries its count-space variance `2b^2` in `noise_var_col`, instead of
    a separate `<measure>_noise_var` measure row. One scan of `from_table`
    with no self-join, for consumers that would otherwise join
    `noise_long_table`'s output back onto the source rows.

    Output columns: `select_cols`, `value_col`, `noise_var_col`. Passthrough
    rows keep their value with a NULL `noise_var_col`. Rows whose measure is in
    neither set are dropped; run `raise_on_invalid_measures` first. No
    provenance columns are emitted.
    """
    if algo != DEFAULT_ALGO:
        raise NotImplementedError(f"algo {algo!r} not implemented; only {DEFAULT_ALGO!r}")
    if not measure_epsilons:
        raise ValueError("measure_epsilons is empty")
    params: dict = {"secret_key": secret_key}
    eps_rows = []
    for ii, (measure, epsilon) in enumerate(sorted(measure_epsilons.items())):
        scale = count_noise_scale(epsilon)
        params.update(
            {
                f"measure_{ii}": measure,
                f"eps_tok_{ii}": _epsilon_token(epsilon),
                f"b_{ii}": scale,
                f"noise_var_{ii}": 2.0 * scale * scale,
            }
        )
        eps_rows.append(
            f"(%(measure_{ii})s, %(eps_tok_{ii})s, %(b_{ii})s::double precision, %(noise_var_{ii})s::double precision)"
        )
    for ii, measure in enumerate(sorted(passthrough_measures)):
        params[f"passthrough_{ii}"] = measure
        eps_rows.append(f"(%(passthrough_{ii})s, NULL, NULL::double precision, NULL::double precision)")

    carried = ", ".join(select_cols)
    key = _key_sql(key_cols, measure_col, "_dp_eps_tok")
    sql = f"""
SELECT {carried},
       CASE WHEN b IS NULL THEN {value_col} ELSE ({value_col} + {_NOISE}) END AS {value_col},
       _dp_noise_var AS {noise_var_col}
FROM (
    SELECT {carried}, {value_col}, _dp_b AS b, _dp_noise_var, {_U_FOLD} AS u
    FROM (
        SELECT {carried}, {value_col}, _dp_b, _dp_noise_var,
               CASE WHEN _dp_eps_tok IS NOT NULL
                    THEN hmac(convert_to({key}, 'UTF8'), %(secret_key)s, 'sha256') END AS d
        FROM {from_table}
        JOIN (VALUES {", ".join(eps_rows)}) AS _dp_eps(_dp_measure, _dp_eps_tok, _dp_b, _dp_noise_var)
            ON {measure_col} = _dp_measure
    ) hashed
) folded
"""
    return sql, params


def raise_on_invalid_measures(
    cur,
    from_table: str,
    *,
    measure_epsilons: "Mapping[str, Fraction | int | float]",
    passthrough_measures: Collection[str],
    measure_col: str = "measure",
    key_cols: Sequence[str] = ("geo_value", "time_value"),
) -> None:
    """Pre-flight for `noise_long_table`, run on an open cursor.

    Every measure present must be noised or explicitly allowlisted, at least
    one noised measure must be present, and no identity field may contain the
    reserved '|' separator (which would break canonical-key injectivity).
    """
    sep_pred = " OR ".join(f"position('{_KEY_SEPARATOR}' in {c}::text) > 0" for c in key_cols)
    cur.execute(
        f"""
SELECT
    ARRAY(SELECT DISTINCT {measure_col} FROM {from_table}
          WHERE {measure_col} != ALL(%(noised)s) AND {measure_col} != ALL(%(passthrough)s)
          ORDER BY 1) AS unlisted_measures,
    (SELECT count(*) FROM {from_table} WHERE {measure_col} = ANY(%(noised)s)) AS noised_present,
    (SELECT count(*) FROM {from_table} WHERE {sep_pred}) AS separator_rows
""",
        {"noised": sorted(measure_epsilons), "passthrough": sorted(passthrough_measures)},
    )
    unlisted, noised_present, separator_rows = cur.fetchone()
    if unlisted:
        raise ValueError(
            f"measures {sorted(unlisted)} in {from_table} are neither in measure_epsilons "
            f"{sorted(measure_epsilons)} nor in passthrough_measures "
            f"{sorted(passthrough_measures)}; add each to one or the other "
            f"(un-noised passthrough must be a deliberate allowlist entry)"
        )
    if not noised_present:
        raise ValueError(
            f"none of the configured measures {sorted(measure_epsilons)} "
            f"were found in {from_table}; the release would ship completely un-noised"
        )
    # A measure must not be listed in both `measure_epsilons` keys and
    # `passthrough_measures`. It will cause a duplicate key error
    # downstream.
    duplicate_measures = [k for k in measure_epsilons.keys() if k in passthrough_measures]
    if duplicate_measures:
        raise ValueError(
            f"measures {sorted(duplicate_measures)} were listed to be both noised and "
            f"unnoised; this would duplicate the measures and cause a key collision dowstream"
        )
    if separator_rows:
        raise ValueError(
            f"{separator_rows} rows in {from_table} have an identity field containing "
            f"the reserved separator {_KEY_SEPARATOR!r}; sanitize upstream"
        )
