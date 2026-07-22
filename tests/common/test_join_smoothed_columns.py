"""Real-postgres tests for include/sql/common/join_smoothed_columns.sql.

Exercises rejoining N independently-computed single-column tables (e.g. one
call to smooth_long_table.sql per column of an originally wide table) back
into a single wide row per key_cols: the driving key set is the UNION across
all input tables, so a column missing on a key combination that another
column has just comes back NULL there, rather than being dropped or having
one column's range silently gate another's.
"""

from datetime import date

import polars as pl
import pytest

from tests.conftest import CONSTS, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "common" / "join_smoothed_columns.sql"
OUT = f"test_schema.join_out__{CONSTS.DEFAULT_DS_NODASH}"
T1 = f"test_schema.join_t1__{CONSTS.DEFAULT_DS_NODASH}"
T2 = f"test_schema.join_t2__{CONSTS.DEFAULT_DS_NODASH}"


def _write(pg_hook, table, value_col, rows: list[tuple[str, date, float]]):
    """rows: (geo_value, time_value, value). value_col names the value column,
    matching how smooth_long_table.sql names its output column after value_col.
    """
    df = pl.DataFrame(
        {
            "geo_value": [r[0] for r in rows],
            "time_value": [r[1] for r in rows],
            value_col: [r[2] for r in rows],
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(
        df,
        table,
        schema_types={"geo_value": "varchar", "time_value": "date", value_col: "float8"},
        mode="drop-create",
    )


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {T1}; DROP TABLE IF EXISTS {T2}; DROP TABLE IF EXISTS {OUT};")


def _run_join(pg_hook):
    params = {
        "params": {
            "source": "test_schema",
            "to_table_name": f"join_out__{CONSTS.DEFAULT_DS_NODASH}",
            "key_cols": ["geo_value", "time_value"],
            "tables": {
                "col_a": f"join_t1__{CONSTS.DEFAULT_DS_NODASH}",
                "col_b": f"join_t2__{CONSTS.DEFAULT_DS_NODASH}",
            },
        }
    }
    run_sql_file(pg_hook, SQL, params)


def _out_rows(pg_hook) -> list[dict]:
    df = get_table_data(pg_hook, OUT, "polars").sort(["geo_value", "time_value"])
    return df.to_dicts()


def test_matching_keys_join_both_columns(pg_hook_delphi):
    d = [date(2025, 1, n) for n in range(1, 4)]
    _write(pg_hook_delphi, T1, "col_a", [("A", d[n], float(n + 1)) for n in range(3)])
    _write(pg_hook_delphi, T2, "col_b", [("A", d[n], float(10 * (n + 1))) for n in range(3)])

    _run_join(pg_hook_delphi)
    rows = _out_rows(pg_hook_delphi)

    assert rows == [
        {"geo_value": "A", "time_value": d[0], "col_a": 1.0, "col_b": 10.0},
        {"geo_value": "A", "time_value": d[1], "col_a": 2.0, "col_b": 20.0},
        {"geo_value": "A", "time_value": d[2], "col_a": 3.0, "col_b": 30.0},
    ]


def test_key_present_in_only_one_table_yields_null_for_the_other(pg_hook_delphi):
    """col_a has a real day (Jan 4) that col_b's own table never reports at all --
    since the two source tables can have genuinely different real-data ranges
    (per smooth_long_table's per-series bounds), the driving key set is the
    UNION of both, not an inner join keyed off either one.
    """
    d = [date(2025, 1, n) for n in range(1, 5)]
    _write(pg_hook_delphi, T1, "col_a", [("A", d[n], float(n + 1)) for n in range(4)])  # Jan1-4
    _write(pg_hook_delphi, T2, "col_b", [("A", d[n], float(10 * (n + 1))) for n in range(3)])  # Jan1-3 only

    _run_join(pg_hook_delphi)
    rows = _out_rows(pg_hook_delphi)

    assert rows == [
        {"geo_value": "A", "time_value": d[0], "col_a": 1.0, "col_b": 10.0},
        {"geo_value": "A", "time_value": d[1], "col_a": 2.0, "col_b": 20.0},
        {"geo_value": "A", "time_value": d[2], "col_a": 3.0, "col_b": 30.0},
        {"geo_value": "A", "time_value": d[3], "col_a": 4.0, "col_b": None},
    ]


def test_multiple_geo_values_join_independently(pg_hook_delphi):
    d = date(2025, 1, 1)
    _write(pg_hook_delphi, T1, "col_a", [("A", d, 1.0), ("B", d, 2.0)])
    _write(pg_hook_delphi, T2, "col_b", [("A", d, 100.0)])  # B missing from col_b entirely

    _run_join(pg_hook_delphi)
    rows = _out_rows(pg_hook_delphi)

    assert rows == [
        {"geo_value": "A", "time_value": d, "col_a": 1.0, "col_b": 100.0},
        {"geo_value": "B", "time_value": d, "col_a": 2.0, "col_b": None},
    ]


def test_rerun_is_idempotent(pg_hook_delphi):
    """Regression test for the DROP-TABLE-swallowed-into-comment class of bug
    (see smooth_long_table's own idempotency test): running the macro twice
    against the same to_table must not error.
    """
    d = date(2025, 1, 1)
    _write(pg_hook_delphi, T1, "col_a", [("A", d, 1.0)])
    _write(pg_hook_delphi, T2, "col_b", [("A", d, 100.0)])

    _run_join(pg_hook_delphi)
    _run_join(pg_hook_delphi)
    rows = _out_rows(pg_hook_delphi)

    assert rows == [{"geo_value": "A", "time_value": d, "col_a": 1.0, "col_b": 100.0}]
