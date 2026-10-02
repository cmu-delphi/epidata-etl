"""Tests for the PRF-keyed DP noise module (dp_noise.py).

Two layers:

- Pure primitives (epsilon token, scale, secrets, config resolution, key
  expression) -- no Airflow, no postgres.
- The noise SQL itself, against a live Postgres with pgcrypto (the
  data-postgres image has it; defaults to 127.0.0.1:5433, override with
  DATA_POSTGRES_HOST/PORT, skips when unreachable), pinned by GOLDEN VECTORS.

WHY GOLDEN VECTORS (read before "fixing" a failure there): the invariant tests
would keep passing if the canonical-key format silently changed (separator,
field ordering, date formatting, epsilon token) or the HMAC->uniform fold were
altered. Per docs/DIFFERENTIAL_PRIVACY.md appendix C, that drift is the #1
fragility: it re-randomizes every quantile `u` with NO error, silently
reopening the two-scale averaging attack against already-released noise. The
vectors freeze the exact wire format; they were generated from an independent
hand implementation of the spec (see the comment on _GOLDEN). If one FAILS,
decide which of these is true BEFORE touching the constants:
  1. You broke reproducibility of already-released noise (a bug) -- fix the
     code, not the test.
  2. You are KNOWINGLY starting a new release epoch -- update the constants
     deliberately and coordinate a re-noise.
"""

import os
from fractions import Fraction

import psycopg2
import pytest

from dags.common.pipeline.utils.dp_noise import (
    DpConfig,
    _epsilon_token,
    _key_expr,
    count_noise_scale,
    derive_source_secret,
    noise_counts_prf,
    noise_long_table,
    noise_measure_rows,
    raise_on_invalid_measures,
    resolve_dp_config,
)

# Fixed secret used only for these tests (>=32 chars; never a real key).
_KEY = b"golden-vector-test-key-0123456789ab"


# --- epsilon handling ---------------------------------------------------------


def test_epsilon_token_reduces_equal_epsilons_to_one_token():
    """Equal epsilons written differently (1/2 vs 2/4) MUST reduce to one token;
    otherwise the same scale would draw under two independent u -- the averaging
    attack. Reduction (gcd) is load-bearing, not cosmetic."""
    assert _epsilon_token(Fraction(1, 2)) == _epsilon_token(Fraction(2, 4)) == "1/2"
    # float and Fraction spellings of the same value also collapse.
    assert _epsilon_token(0.5) == _epsilon_token(Fraction(1, 2))


@pytest.mark.parametrize(
    ("epsilon", "token"),
    [(1.0, "1/1"), (0.5, "1/2"), (0.25, "1/4"), (4.0, "4/1"), (Fraction(1, 3), "1/3"), (2, "2/1")],
)
def test_epsilon_token_forms(epsilon, token):
    """Golden freeze of the token format: ints and nice float literals coerce
    losslessly; Fractions are exact; 1 renders "1/1" (never Fraction's "1")."""
    assert _epsilon_token(epsilon) == token


@pytest.mark.parametrize("epsilon", [0.0, -1.0])
def test_non_positive_epsilon_rejected(epsilon):
    with pytest.raises(ValueError):
        _epsilon_token(epsilon)
    with pytest.raises(ValueError):
        count_noise_scale(epsilon)


def test_count_noise_scale_is_exact_for_rationals():
    """b = Δ/ε via exact rational division, floated once: ε=1/3 -> exactly 3.0."""
    assert count_noise_scale(Fraction(1, 3)) == 3.0
    assert count_noise_scale(4.0) == 0.25
    assert count_noise_scale(Fraction(1, 14)) == 14.0


# --- canonical key expression ---------------------------------------------------


def test_golden_key_expr_field_ordering_and_separator():
    """Freeze the canonical-key SQL: identity fields ascending by column NAME
    (regardless of key_cols order), then measure, then epsilon token, joined by
    '|'. Any drift here re-randomizes every u."""
    expr = _key_expr(("time_value", "geo_value", "age_group"), "m", "e")
    assert expr == (
        "age_group::text || '|' || geo_value::text || '|' || time_value::text"
        " || '|' || %(m)s || '|' || %(e)s"
    )


def test_noise_counts_prf_rejects_unimplemented_algo():
    """Only hmac-sha256 is implemented; a config naming another algo must fail
    loud rather than silently stamp a lie."""
    with pytest.raises(NotImplementedError):
        noise_counts_prf("t", secret_key=_KEY, measure="m", algo="blake2b")


# --- secrets -------------------------------------------------------------------


def test_derive_source_secret_rejects_missing_master(monkeypatch):
    monkeypatch.delenv("DP_MASTER_SECRET_KEY", raising=False)
    with pytest.raises(RuntimeError):
        derive_source_secret("sleepcycle-1")


def test_derive_source_secret_rejects_short_master(monkeypatch):
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "too-short")
    with pytest.raises(RuntimeError):
        derive_source_secret("sleepcycle-1")


def test_derive_source_secret_rejects_empty_source_key(monkeypatch):
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "a" * 32)
    with pytest.raises(ValueError):
        derive_source_secret("")


def test_derive_source_secret_is_deterministic(monkeypatch):
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "a" * 32)
    assert derive_source_secret("sleepcycle-1") == derive_source_secret("sleepcycle-1")


def test_derive_source_secret_separates_sources(monkeypatch):
    """Two source_keys under one master derive different secrets -- structural
    domain separation. Bumping the epoch counter is a per-source re-release."""
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "a" * 32)
    assert derive_source_secret("sleepcycle-1") != derive_source_secret("nickel-1")
    assert derive_source_secret("sleepcycle-1") != derive_source_secret("sleepcycle-2")


def test_derive_source_secret_master_rotation_changes_all_sources(monkeypatch):
    """Rotating the single master re-derives every source's secret at once (a
    global release epoch), unlike a source-key bump which is per-source."""
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "a" * 32)
    before = derive_source_secret("sleepcycle-1")
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "b" * 32)
    assert derive_source_secret("sleepcycle-1") != before


# --- config resolution -----------------------------------------------------------


def test_resolve_dp_config_picks_latest_applicable():
    """A snapshot resolves to the config whose valid_from is the latest at or
    before its source_time (reproducibility: old snapshots keep old configs)."""
    configs = [
        DpConfig(valid_from="2000-01-01", measure_epsilons={"m": 1.0}),
        DpConfig(valid_from="2026-01-01", measure_epsilons={"m": 0.5}),
    ]
    assert resolve_dp_config(configs, "2025-12-31").measure_epsilons == {"m": 1.0}
    assert resolve_dp_config(configs, "2026-06-15").measure_epsilons == {"m": 0.5}


def test_resolve_dp_config_raises_before_first_config():
    """A snapshot older than the earliest config is a misconfiguration -- refuse
    rather than silently shipping un-noised."""
    configs = [DpConfig(valid_from="2026-01-01", measure_epsilons={"m": 1.0})]
    with pytest.raises(ValueError):
        resolve_dp_config(configs, "2025-06-01")


def test_dp_config_key_epoch_defaults_to_one():
    """The default epoch yields the source key "<base>-1", so a config with no
    explicit key_epoch has a stable, well-defined PRF key."""
    assert DpConfig(valid_from="2000-01-01", measure_epsilons={"m": 1.0}).key_epoch == 1


def test_resolve_dp_config_scopes_key_epoch_by_source_time(monkeypatch):
    """A key_epoch bump on a new-dated config re-noises only forward: earlier
    snapshots resolve the earlier epoch, later ones the new epoch, and the
    composed source keys derive different PRF secrets."""
    configs = [
        DpConfig(valid_from="2000-01-01", measure_epsilons={"m": 1.0}, key_epoch=1),
        DpConfig(valid_from="2026-01-01", measure_epsilons={"m": 1.0}, key_epoch=2),
    ]
    old = resolve_dp_config(configs, "2025-12-31")
    new = resolve_dp_config(configs, "2026-06-15")
    assert (old.key_epoch, new.key_epoch) == (1, 2)

    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "z" * 32)
    assert derive_source_secret(f"sleepcycle-{old.key_epoch}") != derive_source_secret(f"sleepcycle-{new.key_epoch}")


# --- the noise SQL, against live Postgres ----------------------------------------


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
    cur.execute("DROP TABLE IF EXISTS _dp_test_in;")
    cur.close()
    conn.close()


_ROWS = [
    ("06001", "2025-07-01", 34.0),
    ("06003", "2025-07-01", 1.5),
    ("36061", "2025-07-02", 2500.0),
]

# geo_value -> (u, scale, noise_var, value), exact float64s from an
# independent hand implementation of the spec (hashlib/hmac + math, no SQL):
# u = (int.from_bytes(digest[:6], "big") + 0.5) / 2**48, then
# value + -b*sign(u-1/2)*log1p(-2*abs(u-1/2)). measure="pct_cough_2_plus",
# _KEY above.
_GOLDEN = {
    4.0: {
        "06001": (0.5851524232494487, 0.25, 0.125, 34.04667423264889),
        "06003": (0.18289325926661526, 0.25, 0.125, 1.2485736503869023),
        "36061": (0.12320036470952012, 0.25, 0.125, 2499.6498009782445),
    },
    Fraction(1, 14): {
        "06001": (0.8923266689343077, 14.0, 392.0, 55.49708634276436),
        "06003": (0.3660722559369294, 14.0, 392.0, -2.8648830947820425),
        "36061": (0.3945780528856577, 14.0, 392.0, 2496.684924249749),
    },
}
# u, scale, and noise_var must match bit-for-bit: the 48-bit fold is exact in
# float64 at every step, and scale/noise_var are bound parameters. The noised
# value gets a 1e-12 absolute slack: on the exact u grid the log argument
# 1 - 2|u-1/2| is the same exact real number on both sides, so any difference
# is purely Postgres ln vs the reference log1p rounding that shared argument
# (~1 ulp of the noise term; DIFFERENTIAL_PRIVACY.md appendix F).
_VALUE_ATOL = 1e-12


def _load(cur, rows, measure: str | None = None) -> None:
    measure_col = ", measure text" if measure else ""
    cur.execute(
        f"DROP TABLE IF EXISTS _dp_test_in;"
        f"CREATE TABLE _dp_test_in (geo_value text, time_value text{measure_col}, value double precision);"
    )
    for geo, time, value in rows:
        if measure:
            cur.execute("INSERT INTO _dp_test_in VALUES (%s,%s,%s,%s)", (geo, time, measure, value))
        else:
            cur.execute("INSERT INTO _dp_test_in VALUES (%s,%s,%s)", (geo, time, value))


def _fetch(cur, sql: str, params: dict) -> dict[str, dict]:
    cur.execute(sql, params)
    cols = [c.name for c in cur.description]
    return {row[cols.index("geo_value")]: dict(zip(cols, row)) for row in cur.fetchall()}


@pytest.mark.parametrize("epsilon", [4.0, Fraction(1, 14)])
def test_golden_noise_vectors(pg_cursor, epsilon):
    """Freeze the whole pipeline end to end: fixed secret + fixed counts ->
    exact u/scale/noise_var and the noised value. Guards the canonical key
    string, the HMAC fold, and the noise term together -- any one drifting
    breaks this. See the module docstring before editing the constants."""
    _load(pg_cursor, _ROWS)
    sql, params = noise_counts_prf("_dp_test_in", secret_key=_KEY, measure="pct_cough_2_plus", epsilon=epsilon)
    rows = _fetch(pg_cursor, sql, params)
    assert len(rows) == len(_ROWS)

    for geo, (u, scale, noise_var, value) in _GOLDEN[epsilon].items():
        r = rows[geo]
        assert r["u"] == u, f"u drift at {geo}: {r['u']!r} != {u!r}"
        assert r["scale"] == scale
        assert r["noise_var"] == noise_var
        assert abs(r["value"] - value) <= _VALUE_ATOL, f"value drift at {geo}: {r['value']!r} != {value!r}"
        assert (r["key_version"], r["algo"]) == ("v1", "hmac-sha256")


def test_revision_reuses_quantile(pg_cursor):
    """Same key, revised count: u is reused and the data-independent scale
    (b = Δ/ε) is unchanged -- revisions spend the budget once."""
    kwargs = dict(secret_key=_KEY, measure="pct_cough_2_plus", epsilon=4.0)
    _load(pg_cursor, _ROWS)
    sql, params = noise_counts_prf("_dp_test_in", **kwargs)
    base = _fetch(pg_cursor, sql, params)

    _load(pg_cursor, [(g, t, v + 5.0) for g, t, v in _ROWS])
    rev = _fetch(pg_cursor, sql, params)

    for geo in base:
        assert base[geo]["u"] == rev[geo]["u"]
        assert base[geo]["scale"] == rev[geo]["scale"]


def test_long_table_noises_and_passes_through(pg_cursor):
    """Configured measures are noised (moved off their input value) and get a
    companion `<measure>_noise_var` MEASURE ROW carrying 2*b^2 on the same
    keys -- a plain measure, so geomap/smoothing propagate it with no
    DP-specific plumbing. Allowlisted measures ride through untouched with null
    provenance stamps and NO variance row (the consumer coalesces to 0)."""
    cur = pg_cursor
    cur.execute(
        "DROP TABLE IF EXISTS _dp_test_in;"
        "CREATE TABLE _dp_test_in (geo_value text, time_value text, measure text, value double precision);"
        "INSERT INTO _dp_test_in VALUES"
        " ('06001','2025-07-01','pct_cough_2_plus',34.0),"
        " ('06001','2025-07-01','user_count',1700.0);"
    )
    raise_on_invalid_measures(
        cur, "_dp_test_in", measure_epsilons={"pct_cough_2_plus": 4.0}, passthrough_measures={"user_count"}
    )
    sql, params = noise_long_table(
        "_dp_test_in", secret_key=_KEY, measure_epsilons={"pct_cough_2_plus": 4.0}, passthrough_measures={"user_count"}
    )
    cur.execute(sql, params)
    cols = [c.name for c in cur.description]
    rows = {row[cols.index("measure")]: dict(zip(cols, row)) for row in cur.fetchall()}

    b = count_noise_scale(4.0)
    assert rows["pct_cough_2_plus"]["value"] != 34.0
    assert rows["pct_cough_2_plus_noise_var"]["value"] == 2.0 * b * b
    assert (rows["pct_cough_2_plus_noise_var"]["geo_value"], rows["pct_cough_2_plus_noise_var"]["time_value"]) == (
        rows["pct_cough_2_plus"]["geo_value"],
        rows["pct_cough_2_plus"]["time_value"],
    )
    assert rows["user_count"]["value"] == 1700.0
    assert "user_count_noise_var" not in rows
    assert "noise_var" not in cols
    assert rows["user_count"]["u"] is None and rows["user_count"]["key_version"] is None


def test_measure_rows_match_long_table(pg_cursor):
    """noise_measure_rows is a one-pass reshaping of noise_long_table, not new
    noise: every noised value must equal noise_long_table's bit for bit, the
    variance column must equal its `<measure>_noise_var` row, passthrough rows
    must keep their value with NULL variance, and carried columns ride along."""
    cur = pg_cursor
    cur.execute(
        "DROP TABLE IF EXISTS _dp_test_in;"
        "CREATE TABLE _dp_test_in (geo_value text, time_value text, measure text, value double precision, denom double precision);"
        "INSERT INTO _dp_test_in VALUES"
        " ('06001','2025-07-01','flu',34.0,100.0),"
        " ('06003','2025-07-01','flu',0.0,0.0),"
        " ('06001','2025-07-01','covid',2.0,100.0),"
        " ('06001','2025-07-02','covid',5.0,90.0),"
        " ('06001','2025-07-01','total',100.0,100.0);"
    )
    kwargs = dict(
        secret_key=_KEY,
        measure_epsilons={"flu": 4.0, "covid": Fraction(1, 3)},
        passthrough_measures={"total"},
        measure_col="measure",
    )
    long_sql, long_params = noise_long_table("_dp_test_in", **kwargs)
    cur.execute(long_sql, long_params)
    cols = [c.name for c in cur.description]
    long_rows = {
        (row[cols.index("geo_value")], row[cols.index("time_value")], row[cols.index("measure")]): row[cols.index("value")]
        for row in cur.fetchall()
    }

    sql, params = noise_measure_rows(
        "_dp_test_in", select_cols=["geo_value", "time_value", "measure", "denom"], **kwargs
    )
    cur.execute(sql, params)
    cols = [c.name for c in cur.description]
    assert cols == ["geo_value", "time_value", "measure", "denom", "value", "noise_var"]
    rows = cur.fetchall()
    assert len(rows) == 5

    for geo, time, measure, denom, value, noise_var in rows:
        key = (geo, time, measure)
        assert value == long_rows[key], f"value drift at {key}"
        assert noise_var == long_rows.get((geo, time, f"{measure}_noise_var"))
    by_key = {row[:3]: row for row in rows}
    assert by_key[("06001", "2025-07-01", "total")][3:] == (100.0, 100.0, None)
    assert by_key[("06001", "2025-07-02", "covid")][3] == 90.0


def test_validation_rejects_unlisted_measure(pg_cursor):
    """A measure that is neither noised nor allowlisted must fail loud, naming
    the offender -- otherwise a maintainer who adds a measure but forgets its DP
    config ships it published un-noised in silence."""
    _load(pg_cursor, _ROWS, measure="stray_measure")
    with pytest.raises(ValueError, match="stray_measure"):
        raise_on_invalid_measures(
            pg_cursor, "_dp_test_in", measure_epsilons={"pct_cough_2_plus": 1}, passthrough_measures=set()
        )


def test_validation_rejects_when_no_configured_measure_present(pg_cursor):
    """Silent no-op noise would ship an un-noised release; refuse instead."""
    _load(pg_cursor, _ROWS, measure="user_count")
    with pytest.raises(ValueError, match="un-noised"):
        raise_on_invalid_measures(
            pg_cursor, "_dp_test_in", measure_epsilons={"pct_cough_2_plus": 1}, passthrough_measures={"user_count"}
        )


def test_validation_rejects_separator_in_identity_field(pg_cursor):
    """The '|' separator inside an identity field would break canonical-key
    injectivity (two different identities could serialize to one key)."""
    _load(pg_cursor, [("06|001", "2025-07-01", 1.0)], measure="pct_cough_2_plus")
    with pytest.raises(ValueError, match="separator"):
        raise_on_invalid_measures(
            pg_cursor, "_dp_test_in", measure_epsilons={"pct_cough_2_plus": 1}, passthrough_measures=set()
        )
