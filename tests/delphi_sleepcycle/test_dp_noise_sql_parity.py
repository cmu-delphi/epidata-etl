"""Golden-vector parity: the numpy and pgcrypto implementations of
`noise_counts_prf` must agree bit-for-bit.

Requires a live Postgres with pgcrypto (the data-postgres image has it). Defaults
to the local data-postgres at 127.0.0.1:5433; override with DATA_POSTGRES_PORT.
Skips (does not fail) when no database is reachable.
"""

import os

import polars as pl
import psycopg2
import pytest

from dags.delphi_sleepcycle.utils.dp_noise import noise_counts_prf
from dags.delphi_sleepcycle.utils.dp_noise_sql import noise_counts_prf_sql

_KEY = b"demo-not-a-real-secret"


@pytest.fixture
def pg_cursor():
    try:
        conn = psycopg2.connect(
            host=os.getenv("DATA_POSTGRES_HOST", "localhost"),
            port=int(os.getenv("DATA_POSTGRES_PORT", 5433)),
            user="postgres",
            password="postgres",
            dbname="postgres",
            connect_timeout=5,
        )
    except psycopg2.OperationalError as e:
        pytest.skip(f"Could not connect to data Postgres: {e}")
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto;")
    yield cur
    cur.execute("DROP TABLE IF EXISTS _dp_parity_in;")
    cur.close()
    conn.close()


def _sample() -> pl.DataFrame:
    # value is the numerator count.
    return pl.DataFrame(
        {
            "geo_value": ["06001", "06003", "36061", "48201", "27127"],
            "time_value": ["2025-07-01"] * 5,
            "value": [34.0, 1.5, 2500.0, 120.0, 7.0],
        }
    )


def _load(cur, df: pl.DataFrame) -> None:
    cur.execute(
        "DROP TABLE IF EXISTS _dp_parity_in;"
        "CREATE TABLE _dp_parity_in (geo_value text, time_value text, value double precision);"
    )
    for r in df.iter_rows(named=True):
        cur.execute("INSERT INTO _dp_parity_in VALUES (%(geo_value)s,%(time_value)s,%(value)s)", r)


def _run_sql(cur, **kwargs) -> dict[str, dict]:
    sql, params = noise_counts_prf_sql("_dp_parity_in", secret_key=_KEY, **kwargs)
    cur.execute(sql, params)
    cols = [c.name for c in cur.description]
    return {row[cols.index("geo_value")]: dict(zip(cols, row)) for row in cur.fetchall()}


@pytest.mark.parametrize(
    "kwargs",
    [
        dict(measure="pct_cough_2_plus", epsilon_ref=4.0),
        dict(measure="avg_cough", epsilon_ref=1.0, privacy_level="event"),
        dict(measure="pct_cough_2_plus", epsilon_ref=2.0, days_in_window=7, n_geos=50),
    ],
)
def test_python_sql_parity(pg_cursor, kwargs):
    df = _sample()
    _load(pg_cursor, df)

    py = noise_counts_prf(df, secret_key=_KEY, **kwargs).sort("geo_value")
    sql_rows = _run_sql(pg_cursor, **kwargs)

    for r in py.iter_rows(named=True):
        s = sql_rows[r["geo_value"]]
        # Bit-for-bit: same float64, no tolerance.
        assert r["u"] == s["u"], f"u mismatch {r['geo_value']}"
        assert r["scale"] == s["scale"], f"scale mismatch {r['geo_value']}"
        assert r["value"] == s["value"], f"value mismatch {r['geo_value']}"
        assert (r["key_version"], r["algo"], r["canon_version"]) == (
            s["key_version"],
            s["algo"],
            s["canon_version"],
        )


def test_revision_reuses_quantile_in_sql(pg_cursor):
    """Same key, revised count: SQL must reuse u and keep the data-independent
    scale (b_count = Δ/ε), matching Python."""
    kwargs = dict(measure="pct_cough_2_plus", epsilon_ref=4.0)
    df = _sample()

    _load(pg_cursor, df)
    base = _run_sql(pg_cursor, **kwargs)

    revised = df.with_columns(value=pl.col("value") + 5.0)
    _load(pg_cursor, revised)
    rev = _run_sql(pg_cursor, **kwargs)

    for geo in df["geo_value"]:
        assert base[geo]["u"] == rev[geo]["u"]
        assert base[geo]["scale"] == rev[geo]["scale"]
