"""Real-postgres tests for nickel's percent-positive + Wilson CI step.

Exercises include/sql/nickel/postprocess_to_percent.sql: the published
value is the exact clipped proportion (no masking), the interval is the Wilson
score interval at z = 1.645 (checked against an independent Python
implementation), proportions are clipped to [0, 1] before the interval is
computed, denom <= 0 rows are dropped rather than published, and a propagated
DP noise variance widens the interval via the c = noise_var / n^2 term.
"""

import math
import copy
from datetime import date

import polars as pl
import pytest

from tests.conftest import CONSTS, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "nickel" / "postprocess_to_percent.sql"
SRC = f"test_schema.pct_src__{CONSTS.DEFAULT_DS_NODASH}"
OUT = f"test_schema.pct_out__{CONSTS.DEFAULT_DS_NODASH}"

PARAMS = {
    "params": {
        "source": "test_schema",
        "from_table_name": f"pct_src__{CONSTS.DEFAULT_DS_NODASH}",
        "to_table_name": f"pct_out__{CONSTS.DEFAULT_DS_NODASH}",
        "value_col": "value",
        "reference_col": "denom",
        "keep_geos": ("county", "nation"),
        "keep_specific_keys": [],
        # If no real signal names used, signal names should be returned unchanged.
        "sig_name_map": [("zz", "zz")],
    }
}

Z = 1.645


def _wilson(p: float, n: float, noise_var: float = 0.0) -> tuple[float, float]:
    """Independent noise-folded Wilson score interval (percent scale) to check
    the SQL against. c = noise_var / n^2 is the propagated DP noise variance
    converted to proportion space; 0 gives the plain Wilson interval."""
    c = noise_var / n**2
    center = (p + Z**2 / (2 * n)) / (1 + Z**2 / n)
    margin = Z * math.sqrt(p * (1 - p) / n + Z**2 / (4 * n**2) + c * (1 + Z**2 / n)) / (1 + Z**2 / n)
    return max(center - margin, 0) * 100, min(center + margin, 1) * 100


def _write_src(pg_hook, rows: list[tuple[str, float, float]], noise_vars: list[float | None] | None = None, signal_name: str = "s"):
    """rows: (geo_value, value, denom) on a fixed date/signal/age_group."""
    df = pl.DataFrame(
        {
            "signal": [signal_name] * len(rows),
            "geo_type": ["county"] * len(rows),
            "geo_value": [r[0] for r in rows],
            "age_group": ["all"] * len(rows),
            "fill_method": ["zero"] * len(rows),
            "time_value": [date(2025, 1, 1)] * len(rows),
            "value": [r[1] for r in rows],
            "denom": [r[2] for r in rows],
            "noise_var": noise_vars if noise_vars is not None else [None] * len(rows),
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(
        df,
        SRC,
        schema_types={
            "signal": "varchar",
            "geo_type": "varchar",
            "geo_value": "varchar",
            "age_group": "varchar",
            "fill_method": "varchar",
            "time_value": "date",
            "value": "float8",
            "denom": "float8",
            "noise_var": "float8",
        },
        mode="drop-create",
    )

def _write_src_state(pg_hook, rows: list[tuple[str, float, float]], noise_vars: list[float | None] | None = None):
    """rows: (geo_value, value, denom) on a fixed date/signal/age_group."""
    df = pl.DataFrame(
        {
            "signal": [f"s{len(rows)}"] * len(rows),
            "geo_type": ["state"] * len(rows),
            "geo_value": [r[0] for r in rows],
            "age_group": [f"all{len(rows)}"] * len(rows),
            "fill_method": ["zero"] * len(rows),
            "time_value": [date(2025, 1, 1)] * len(rows),
            "value": [r[1] for r in rows],
            "denom": [r[2] for r in rows],
            "noise_var": noise_vars if noise_vars is not None else [None] * len(rows),
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(
        df,
        SRC,
        schema_types={
            "signal": "varchar",
            "geo_type": "varchar",
            "geo_value": "varchar",
            "age_group": "varchar",
            "fill_method": "varchar",
            "time_value": "date",
            "value": "float8",
            "denom": "float8",
            "noise_var": "float8",
        },
        mode="append",
    )


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {SRC}; DROP TABLE IF EXISTS {OUT};")


def _out_map(pg_hook) -> dict[str, tuple[float, float, float]]:
    df = get_table_data(pg_hook, OUT, "polars")
    return {r["geo_value"]: (r["value"], r["ci_lower"], r["ci_upper"]) for r in df.to_dicts()}

def _out_map_signal(pg_hook) -> dict[str, tuple[float, float, float]]:
    df = get_table_data(pg_hook, OUT, "polars")
    return {r["geo_value"]: (r["signal"]) for r in df.to_dicts()}


def test_value_and_wilson_bounds(pg_hook_delphi):
    _write_src(pg_hook_delphi, [("A", 5.0, 10.0), ("B", 30.0, 1000.0)])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    for geo, x, n in (("A", 5.0, 10.0), ("B", 30.0, 1000.0)):
        value, lo, hi = out[geo]
        exp_lo, exp_hi = _wilson(x / n, n)
        assert value == pytest.approx(100 * x / n)
        assert lo == pytest.approx(exp_lo)
        assert hi == pytest.approx(exp_hi)
        assert lo < value < hi


def test_zero_denom_rows_dropped(pg_hook_delphi):
    """Wilson is undefined at n=0, so denom<=0 rows are dropped, not NULLed."""
    _write_src(pg_hook_delphi, [("A", 1.0, 0.0), ("B", 1.0, 10.0)])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    assert set(out) == {"B"}


def test_proportion_clipped_before_interval(pg_hook_delphi):
    """A numerator above the denominator (upstream artifact) clips to p=1: the
    published value is exactly 100 and the interval hugs the boundary."""
    _write_src(pg_hook_delphi, [("A", 15.0, 10.0), ("Z", 0.0, 10.0)])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    value, lo, hi = out["A"]
    exp_lo, exp_hi = _wilson(1.0, 10.0)
    assert value == pytest.approx(100.0)
    assert (lo, hi) == (pytest.approx(exp_lo), pytest.approx(exp_hi))
    assert hi == pytest.approx(100.0)

    # p=0: interval starts exactly at 0.
    value, lo, hi = out["Z"]
    assert value == 0.0
    assert lo == 0.0
    assert hi == pytest.approx(_wilson(0.0, 10.0)[1])


def test_noise_var_widens_interval(pg_hook_delphi):
    """A propagated DP noise variance folds into the Wilson margin as
    c = noise_var / n^2: same counts with noise_var > 0 must give a strictly
    wider interval, matching the independent Python implementation. NULL
    noise_var (un-noised passthrough) behaves as 0."""
    _write_src(pg_hook_delphi, [("A", 5.0, 10.0), ("B", 5.0, 10.0)], noise_vars=[8.0, None])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    _, noised_lo, noised_hi = out["A"]
    _, plain_lo, plain_hi = out["B"]
    exp_lo, exp_hi = _wilson(0.5, 10.0, noise_var=8.0)
    assert noised_lo == pytest.approx(exp_lo)
    assert noised_hi == pytest.approx(exp_hi)
    assert noised_lo < plain_lo and plain_hi < noised_hi


def _geocensoring_setup(pg_hook) -> None:
    _write_src(pg_hook, [("A", 5.0, 10.0), ("B", 30.0, 1000.0)]) # signal s, geo_type county, age_group all
    _write_src_state(pg_hook, [("C", 5.0, 10.0), ("D", 30.0, 1000.0)]) # signal s2, geo_type state, age_group all2
    _write_src_state(pg_hook, [("E", 5.0, 10.0), ("F", 30.0, 1000.0), ("G", 5.0, 10.0)]) # signal s3, geo_type state, age_group all3


def test_only_uncensored_geotypes_kept(pg_hook_delphi):
    _geocensoring_setup(pg_hook_delphi)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    # Only county data is kept.
    assert set(out) == {"A", "B"}

def test_keep_single_obs_from_censored_geotype(pg_hook_delphi):
    _geocensoring_setup(pg_hook_delphi)

    params = copy.deepcopy(PARAMS)
    params["params"]["keep_specific_keys"] = [
        # (geo_type, geo_value, signal, age_group)
        ("state", "C", "s2", "all2")
    ]

    run_sql_file(pg_hook_delphi, SQL, params)
    out = _out_map(pg_hook_delphi)

    # Only county data is kept.
    assert set(out) == {"A", "B", "C"}

def test_keep_multiple_obs_from_censored_geotype(pg_hook_delphi):
    _geocensoring_setup(pg_hook_delphi)

    params = copy.deepcopy(PARAMS)
    params["params"]["keep_specific_keys"] = [
        # (geo_type, geo_value, signal, age_group)
        ("state", "C", "s2", "all2"),
        ("state", "F", "s3", "all3")
    ]

    run_sql_file(pg_hook_delphi, SQL, params)
    out = _out_map(pg_hook_delphi)

    # Only county data is kept.
    assert set(out) == {"A", "B", "C", "F"}

def test_signals_renamed_when_specified(pg_hook_delphi):
    params = copy.deepcopy(PARAMS)
    params["params"]["sig_name_map"] = [
        # old name, new name
        ("s2", "s_2_pct_7dav"),
        ("zz", "zz10")
    ]

    # Trigger the s2 rename
    _write_src(pg_hook_delphi, [("A", 2.0, 11.0), ("B", 1.0, 10.0)], signal_name = "s2")

    run_sql_file(pg_hook_delphi, SQL, params)
    out = _out_map_signal(pg_hook_delphi)
    signal_a = out["A"]
    signal_b = out["B"]

    assert set(out) == {"A", "B"}
    assert signal_a == "s_2_pct_7dav"
    assert signal_b == "s_2_pct_7dav"

    # Default signal name "s" should NOT trigger the s2 rename
    _write_src(pg_hook_delphi, [("A", 2.0, 11.0), ("B", 1.0, 10.0)])

    run_sql_file(pg_hook_delphi, SQL, params)
    out = _out_map_signal(pg_hook_delphi)
    signal_a = out["A"]
    signal_b = out["B"]

    assert set(out) == {"A", "B"}
    assert signal_a == "s"
    assert signal_b == "s"
