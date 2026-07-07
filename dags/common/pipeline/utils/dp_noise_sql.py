"""SQL twin of `dp_noise.noise_counts_prf`, via pgcrypto.

The same math as the vectorized numpy version, expressed in Postgres so the DP
step can live in the Jinja-SQL pipeline instead of a Python task. Built as a
parameterized query string (psycopg2 `%(name)s` placeholders) rather than a
Jinja template so that `secret_key` stays a bind parameter -- never inlined into
SQL text, never logged.

The two implementations are a golden-vector pair: tests assert they agree
bit-for-bit on synthetic data against a live Postgres. The contract points that
must stay byte-identical between them:

- canonical key string `field1|...|fieldN|measure` (UTF-8 bytes into HMAC).
  `::text` on a date column yields 'YYYY-MM-DD', matching polars' Date->Utf8
  cast.
- top 8 HMAC bytes -> integer -> ::double precision / 2^64. Casting the exact
  numeric integer to double rounds to 53 bits exactly as numpy's uint64->float64
  does, so the folded `u` matches before any division.
- clip u to [1e-12, 1-1e-12]; ln(1 - 2|u-0.5|) == numpy's log1p(-2|u-0.5|).

Identifiers (table/column names) are interpolated directly (caller-controlled,
like the rest of include/sql); only values are bound.
"""

from dags.common.pipeline.utils.dp_noise import ALGO, CANON_VERSION, KEY_VERSION

# Top-8-bytes big-endian fold, as exact-integer numeric powers of two.
_U_FOLD = (
    "( get_byte(d,0)::numeric*72057594037927936"  # 2^56
    " + get_byte(d,1)::numeric*281474976710656"  # 2^48
    " + get_byte(d,2)::numeric*1099511627776"  # 2^40
    " + get_byte(d,3)::numeric*4294967296"  # 2^32
    " + get_byte(d,4)::numeric*16777216"  # 2^24
    " + get_byte(d,5)::numeric*65536"  # 2^16
    " + get_byte(d,6)::numeric*256"  # 2^8
    " + get_byte(d,7)::numeric )::double precision / (2::double precision^64)"
)


def noise_counts_prf_sql(
    from_table: str,
    *,
    measure: str,
    secret_key: bytes,
    key_cols: "list[str] | None" = None,
    value_col: str = "value",
    days_in_window: int = 1,
    privacy_level: str = "person",
    epsilon_ref: float = 1.0,
    n_geos: int = 1,
) -> tuple[str, dict]:
    """Build the (sql, params) for PRF-keyed Laplace noise on one measure's counts.

    Returns a SELECT yielding all `key_cols`, the noised count `value`, the
    reusable quantile `u`, the count spread `scale` (= b_count = Δ/ε), and the
    metadata stamp columns -- the SQL counterpart of `noise_counts_prf`. Execute
    with a DB-API cursor: `cur.execute(sql, params)`. Mirrors the Python
    operation order so the float results are bit-identical (see module docstring).

    `key_cols` names which table columns form the canonical key in order (e.g.
    `["geo_value", "time_value"]` or `["geo_value", "time_value", "age_group"]`).
    Defaults to `["geo_value", "time_value"]` for backward compatibility.
    The canonical key string concatenated for HMAC is
    `col1::text || '|' || ... || '|' || measure`.
    """
    if key_cols is None:
        key_cols = ["geo_value", "time_value"]

    if privacy_level not in ("person", "event"):
        raise ValueError(f"unknown privacy_level: {privacy_level!r}")
    # Sensitivity of the count (numerator): person -> days_in_window (a person can
    # appear once per day across the window); event -> 1.
    count_sens = "%(days)s::double precision" if privacy_level == "person" else "1.0::double precision"

    noise_expr = "( -b_count * sign(u - 0.5) * ln(1 - 2*abs(u - 0.5)) )"
    value_expr = f"( {value_col} + {noise_expr} )"

    # Build the canonical key string for HMAC: col1::text || '|' || col2::text || ... || '|' || %(measure)s
    key_parts = [f"{col}::text" for col in key_cols]
    key_concat = " || '|' || ".join(key_parts) + " || '|' || %(measure)s"

    key_select = ", ".join(key_cols)

    sql = f"""
WITH h AS (
    SELECT {key_select}, {value_col},
           hmac(
               convert_to({key_concat}, 'UTF8'),
               %(secret_key)s, 'sha256'
           ) AS d
    FROM {from_table}
),
uq AS (
    SELECT {key_select}, {value_col},
           GREATEST(LEAST({_U_FOLD}, 1.0 - 1e-12), 1e-12) AS u
    FROM h
),
sc AS (
    SELECT {key_select}, {value_col}, u,
           ( {count_sens}
             / (%(eps_ref)s::double precision / (%(days)s::double precision * %(n_geos)s::double precision))
           ) AS b_count
    FROM uq
)
SELECT {key_select}, u, b_count AS scale,
       ({value_expr}) AS {value_col},
       %(key_version)s AS key_version,
       %(algo)s AS algo,
       %(canon_version)s AS canon_version
FROM sc
"""
    params = {
        "measure": measure,
        "secret_key": secret_key,
        "days": days_in_window,
        "n_geos": n_geos,
        "eps_ref": epsilon_ref,
        "key_version": KEY_VERSION,
        "algo": ALGO,
        "canon_version": CANON_VERSION,
    }
    return sql, params
