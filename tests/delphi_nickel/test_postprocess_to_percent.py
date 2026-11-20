"""Real-postgres tests for nickel's percent-positive step.

Exercises include/sql/nickel/postprocess_to_percent.sql: the published value is
the exact clipped proportion (no masking), denom <= 0 rows are dropped rather
than published, only the keep geos and keep-list series are published, and
value is the only published column that depends on the denominator.
"""

from datetime import date

import polars as pl
import pytest

import dags.delphi_nickel.utils.constants as CONST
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
    }
}

SCHEMA_TYPES = {
    "signal": "varchar",
    "geo_type": "varchar",
    "geo_value": "varchar",
    "age_group": "varchar",
    "fill_method": "varchar",
    "time_value": "date",
    "value": "float8",
    "denom": "float8",
}


def _write_src(pg_hook, rows: list[tuple[str, float, float]]):
    """rows: (geo_value, value, denom) on a fixed date/signal/age_group."""
    df = pl.DataFrame(
        {
            "signal": ["s"] * len(rows),
            "geo_type": ["county"] * len(rows),
            "geo_value": [r[0] for r in rows],
            "age_group": ["all"] * len(rows),
            "fill_method": ["zero"] * len(rows),
            "time_value": [date(2025, 1, 1)] * len(rows),
            "value": [r[1] for r in rows],
            "denom": [r[2] for r in rows],
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(df, SRC, schema_types=SCHEMA_TYPES, mode="drop-create")


def _write_src_state(pg_hook, rows: list[tuple[str, float, float]]):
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
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(df, SRC, schema_types=SCHEMA_TYPES, mode="append")


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {SRC}; DROP TABLE IF EXISTS {OUT};")


def _out_map(pg_hook) -> dict[str, float]:
    df = get_table_data(pg_hook, OUT, "polars")
    return {r["geo_value"]: r["value"] for r in df.to_dicts()}


def test_value_is_percent(pg_hook_delphi):
    _write_src(pg_hook_delphi, [("A", 5.0, 10.0), ("B", 30.0, 1000.0)])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    assert _out_map(pg_hook_delphi) == {"A": pytest.approx(50.0), "B": pytest.approx(3.0)}


def test_zero_denom_rows_dropped(pg_hook_delphi):
    """A zero-denominator percent is meaningless, so denom<=0 rows are dropped, not NULLed."""
    _write_src(pg_hook_delphi, [("A", 1.0, 0.0), ("B", 1.0, 10.0)])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    assert set(_out_map(pg_hook_delphi)) == {"B"}


def test_proportion_clipped(pg_hook_delphi):
    """DP noise can push a noised numerator outside [0, denom]; value clips to [0, 100]."""
    _write_src(pg_hook_delphi, [("A", 15.0, 10.0), ("Z", -2.0, 10.0)])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    assert _out_map(pg_hook_delphi) == {"A": 100.0, "Z": 0.0}


def test_publishes_no_interval(pg_hook_delphi):
    """An interval lets anyone solve back the exact denominator, so value is the only
    published measure. See dags/delphi_nickel/docs/README.md § No confidence intervals."""
    _write_src(pg_hook_delphi, [("A", 5.0, 10.0)])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    published = ["signal", "geo_type", "geo_value", "age_group", "fill_method", "time_value", "value"]
    assert get_table_data(pg_hook_delphi, OUT, "polars").columns == published
    assert list(CONST.PERC_POS_TABLE_COLUMN_TYPES) == published
    assert CONST.VERSIONING_SCHEMA["value_columns"] == ["value"]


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

    params = PARAMS.copy()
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

    params = PARAMS.copy()
    params["params"]["keep_specific_keys"] = [
        # (geo_type, geo_value, signal, age_group)
        ("state", "C", "s2", "all2"),
        ("state", "F", "s3", "all3")
    ]

    run_sql_file(pg_hook_delphi, SQL, params)
    out = _out_map(pg_hook_delphi)

    # Only county data is kept.
    assert set(out) == {"A", "B", "C", "F"}
