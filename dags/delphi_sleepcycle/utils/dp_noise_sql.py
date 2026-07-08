"""SQL twin of `dp_noise.noise_counts_prf`, via pgcrypto.

The same math as the vectorized numpy version, expressed in Postgres so the DP
step can live in the Jinja-SQL pipeline instead of a Python task. Built as a
parameterized query string (psycopg2 `%(name)s` placeholders) rather than a
Jinja template so that `secret_key` stays a bind parameter -- never inlined into
SQL text, never logged.

The two implementations are a golden-vector pair: `test_dp_noise_sql_parity.py`
asserts they agree bit-for-bit on synthetic data against a live Postgres. The
contract points that must stay byte-identical between them:

- canonical key string `geo|time|measure|release` (UTF-8 bytes into HMAC). `::text` on a
  date column yields 'YYYY-MM-DD', matching polars' Date->Utf8 cast.
- top 8 HMAC bytes -> integer -> ::double precision / 2^64. Casting the exact
  numeric integer to double rounds to 53 bits exactly as numpy's uint64->float64
  does, so the folded `u` matches before any division.
- clip u to [1e-12, 1-1e-12]; ln(1 - 2|u-0.5|) == numpy's log1p(-2|u-0.5|).

Identifiers (table/column names) are interpolated directly (caller-controlled,
like the rest of include/sql); only values are bound.
"""

from dags.delphi_sleepcycle.utils.dp_noise import ALGO, CANON_VERSION, KEY_VERSION, RELEASE_NUM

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
    geo_col: str = "geo_value",
    time_col: str = "time_value",
    value_col: str = "value",
    epsilon: float = 1.0,
) -> tuple[str, dict]:
    """Build the (sql, params) for PRF-keyed Laplace noise on one measure's counts.

    Returns a SELECT yielding the geo/time keys, the noised count `value`, the
    reusable quantile `u`, the count spread `scale` (= b_count = 1/ε), and the
    metadata stamp columns -- the SQL counterpart of `noise_counts_prf`. The input
    `value_col` already holds the numerator count; the noise is added to it
    directly and the result stays a count (the divide back to a percent is the
    final post-process step, not here). Execute with a DB-API cursor:
    `cur.execute(sql, params)`. Mirrors the Python operation order so the float
    results are bit-identical (see module docstring).
    """
    # Add Laplace noise to the count directly; no renormalize, no clip (those are
    # the final post-process). Mirrors the Python op order for bit parity.
    noise_expr = "( -b_count * sign(u - 0.5) * ln(1 - 2*abs(u - 0.5)) )"
    value_expr = f"( {value_col} + {noise_expr} )"

    sql = f"""
WITH h AS (
    SELECT {geo_col} AS geo_value, {time_col} AS time_value, {value_col},
           hmac(
               convert_to({geo_col}::text || '|' || {time_col}::text || '|' || %(measure)s || '|' || %(release_num)s, 'UTF8'),
               %(secret_key)s, 'sha256'
           ) AS d
    FROM {from_table}
),
uq AS (
    SELECT geo_value, time_value, {value_col},
           GREATEST(LEAST({_U_FOLD}, 1.0 - 1e-12), 1e-12) AS u
    FROM h
),
sc AS (
    SELECT geo_value, time_value, {value_col}, u,
           -- Must mirror count_noise_scale in dp_noise.py.
           ( 1.0::double precision / %(eps)s::double precision ) AS b_count
    FROM uq
)
SELECT geo_value, time_value, u, b_count AS scale,
       ({value_expr}) AS {value_col},
       %(key_version)s AS key_version,
       %(algo)s AS algo,
       %(canon_version)s AS canon_version,
       %(release_num)s AS release_num
FROM sc
"""
    params = {
        "measure": measure,
        "secret_key": secret_key,
        "eps": epsilon,
        "key_version": KEY_VERSION,
        "algo": ALGO,
        "canon_version": CANON_VERSION,
        "release_num": str(RELEASE_NUM),
    }
    return sql, params
