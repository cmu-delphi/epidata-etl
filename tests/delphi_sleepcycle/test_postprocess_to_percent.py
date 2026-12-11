"""Real-postgres test for sleepcycle's postprocess_to_percent.sql.

Covers only the DP variance handling: the noise variance arrives as a
`<num>_noise_var` measure row that the smoother SUMs like any other count, so
both the raw and smoothed invocations fold it into Wilson as-is. Un-noised
numerators have no variance row at all.
"""

from datetime import date
from math import sqrt

import polars as pl
import pytest

from tests.conftest import CONSTS, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "sleepcycle" / "postprocess_to_percent.sql"
SRC = f"counts_src__{CONSTS.DEFAULT_DS_NODASH}"
LONG = f"long_out__{CONSTS.DEFAULT_DS_NODASH}"

_Z = 1.645
_TIME = date(2025, 1, 10)
_NUM, _DENOM = 10.0, 100.0
_VAR = 8.0  # the (already geo-summed, already smoothed) noise-variance measure
_M = 4 # present days in the smoothing window

def _params(signal_suffix: str) -> dict:
    return {
        "params": {
            "source": "test_schema",
            "long_table_name": LONG,
            "from_table_name": SRC,
            "signal_suffix": signal_suffix,
            "measure_denominators": {"pct_x": "user_count"},
            "keep_geos": ("state", "hhs"),
            "keep_specific_locations": [],
        }
    }


def _wilson_bounds(noise_var: float, days_in_window: int = 1) -> tuple[float, float]:
    """The template's interval, recomputed independently (see its header)."""
    prop = _NUM / _DENOM
    c = noise_var / _DENOM**2
    denom_daily_avg = _DENOM / days_in_window
    center = (prop + _Z**2 / (2 * denom_daily_avg)) / (1 + _Z**2 / denom_daily_avg)
    margin = (
        _Z
        * sqrt(prop * (1 - prop) / denom_daily_avg + _Z**2 / (4 * denom_daily_avg**2) + c * (1 + _Z**2 / denom_daily_avg))
        / (1 + _Z**2 / denom_daily_avg)
    )
    return 100.0 * (center - margin), 100.0 * (center + margin)


@pytest.fixture
def counts_table(pg_hook_delphi):
    """Writer for the counts table; also creates the empty long table."""
    pg_hook_delphi.log_sql = False

    def write(with_present_count: bool, measures: list[tuple[str, float]]):
        cols = {
            "time_value": [_TIME] * len(measures),
            "geo_type": ["state"] * len(measures),
            "geo_value": ["ca"] * len(measures),
            "measure": [m for m, _ in measures],
            "value": [v for _, v in measures],
        }
        schema = {
            "time_value": "date",
            "geo_type": "varchar",
            "geo_value": "varchar",
            "measure": "varchar",
            "value": "float8",
        }
        if with_present_count:
            cols["present_count_value"] = [_M] * len(measures)
            schema["present_count_value"] = "int"
        pg_hook_delphi.write_polars_df_to_postgres(
            pl.DataFrame(cols, strict=False), f"test_schema.{SRC}", schema_types=schema, mode="drop-create"
        )
        pg_hook_delphi.run(
            f"DROP TABLE IF EXISTS test_schema.{LONG};"
            f"CREATE TABLE test_schema.{LONG} (signal TEXT, geo_type TEXT, geo_value TEXT,"
            f" fill_method TEXT, delphi_derived BOOLEAN NOT NULL, time_value DATE, value DOUBLE PRECISION,"
            f" ci_lower DOUBLE PRECISION, ci_upper DOUBLE PRECISION);"
        )

    yield write
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{SRC}; DROP TABLE IF EXISTS test_schema.{LONG};")


def _row(pg_hook) -> dict:
    df = get_table_data(pg_hook, f"test_schema.{LONG}", "polars")
    assert len(df) == 1
    return df.to_dicts()[0]


@pytest.mark.parametrize("suffix", ["", "_7dav"])
def test_smoothed_and_raw_give_correct_cis(pg_hook_delphi, counts_table, suffix):
    """Raw and SUM-smoothed paths alike: the joined variance measure IS the variance."""
    counts_table(suffix == "_7dav", [("pct_x", _NUM), ("user_count", _DENOM), ("pct_x_noise_var", _VAR)])
    run_sql_file(pg_hook_delphi, SQL, _params(suffix))

    row = _row(pg_hook_delphi)
    lower, upper = _wilson_bounds(_VAR, days_in_window = _M if suffix == "_7dav" else 1)
    assert row["signal"] == f"pct_x{suffix}"
    assert row["value"] == pytest.approx(100.0 * _NUM / _DENOM)
    assert (row["ci_lower"], row["ci_upper"]) == (pytest.approx(lower), pytest.approx(upper))


def test_missing_noise_var_measure_gives_the_plain_wilson_interval(pg_hook_delphi, counts_table):
    """An un-noised numerator emits no variance row; the LEFT JOIN coalesces to 0."""
    counts_table(False, [("pct_x", _NUM), ("user_count", _DENOM)])
    run_sql_file(pg_hook_delphi, SQL, _params(""))

    row = _row(pg_hook_delphi)
    lower, upper = _wilson_bounds(0.0)
    assert (row["ci_lower"], row["ci_upper"]) == (pytest.approx(lower), pytest.approx(upper))
