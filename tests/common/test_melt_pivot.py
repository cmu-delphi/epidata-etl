"""Real-postgres tests for include/sql/common/melt_wide_table.sql and
include/sql/common/pivot_long_table.sql.

The pair is the wide<->long bridge around smooth_long_table.sql: melt a wide
table's N value columns to long rows (measure name as a column), smooth in one
pass with measure as a partition column, pivot back to one wide row per key.
The roundtrip test pins the property the claims/nickel migration relies on:
melt -> pivot reproduces the wide table exactly, NULLs included.
"""

from datetime import date

import polars as pl
import pytest

from tests.conftest import CONSTS, get_table_data, run_sql_file

MELT_SQL = CONSTS.SQL_ROOT / "common" / "melt_wide_table.sql"
PIVOT_SQL = CONSTS.SQL_ROOT / "common" / "pivot_long_table.sql"
WIDE = f"test_schema.mp_wide__{CONSTS.DEFAULT_DS_NODASH}"
LONG = f"test_schema.mp_long__{CONSTS.DEFAULT_DS_NODASH}"
BACK = f"test_schema.mp_back__{CONSTS.DEFAULT_DS_NODASH}"


def _write_wide(pg_hook, rows: list[tuple[str, date, float | None, float | None]]):
    df = pl.DataFrame(
        {
            "geo_value": [r[0] for r in rows],
            "time_value": [r[1] for r in rows],
            "col_a": [r[2] for r in rows],
            "col_b": [r[3] for r in rows],
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(
        df,
        WIDE,
        schema_types={"geo_value": "varchar", "time_value": "date", "col_a": "float8", "col_b": "float8"},
        mode="drop-create",
    )


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {WIDE}; DROP TABLE IF EXISTS {LONG}; DROP TABLE IF EXISTS {BACK};")


def _run_melt(pg_hook):
    run_sql_file(
        pg_hook,
        MELT_SQL,
        {
            "params": {
                "source": "test_schema",
                "from_table_name": f"mp_wide__{CONSTS.DEFAULT_DS_NODASH}",
                "to_table_name": f"mp_long__{CONSTS.DEFAULT_DS_NODASH}",
                "id_cols": ["geo_value", "time_value"],
                "value_cols": ["col_a", "col_b"],
            }
        },
    )


def _run_pivot(pg_hook, from_name=None, to_name=None):
    run_sql_file(
        pg_hook,
        PIVOT_SQL,
        {
            "params": {
                "source": "test_schema",
                "from_table_name": from_name or f"mp_long__{CONSTS.DEFAULT_DS_NODASH}",
                "to_table_name": to_name or f"mp_back__{CONSTS.DEFAULT_DS_NODASH}",
                "id_cols": ["geo_value", "time_value"],
                "measures": ["col_a", "col_b"],
            }
        },
    )


def test_melt_emits_one_row_per_measure_and_keeps_nulls(pg_hook_delphi):
    d = date(2025, 1, 1)
    _write_wide(pg_hook_delphi, [("A", d, 1.0, None)])

    _run_melt(pg_hook_delphi)
    rows = get_table_data(pg_hook_delphi, LONG, "polars").sort(["measure"]).to_dicts()

    # A NULL wide cell melts to a NULL-valued long row -- NOT a missing row.
    # smooth_long_table treats those differently (missing day vs gap date).
    assert rows == [
        {"geo_value": "A", "time_value": d, "measure": "col_a", "value": 1.0},
        {"geo_value": "A", "time_value": d, "measure": "col_b", "value": None},
    ]


def test_pivot_key_set_is_union_across_measures(pg_hook_delphi):
    """A measure trimmed away on a key (per-series bounds in smooth_long_table)
    comes back NULL rather than gating other measures' rows."""
    d = [date(2025, 1, n) for n in range(1, 3)]
    df = pl.DataFrame(
        {
            "geo_value": ["A", "A", "A"],
            "time_value": [d[0], d[1], d[0]],
            "measure": ["col_a", "col_a", "col_b"],
            "value": [1.0, 2.0, 10.0],
        }
    )
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        LONG,
        schema_types={"geo_value": "varchar", "time_value": "date", "measure": "varchar", "value": "float8"},
        mode="drop-create",
    )

    _run_pivot(pg_hook_delphi)
    rows = get_table_data(pg_hook_delphi, BACK, "polars").sort(["time_value"]).to_dicts()

    assert rows == [
        {"geo_value": "A", "time_value": d[0], "col_a": 1.0, "col_b": 10.0},
        {"geo_value": "A", "time_value": d[1], "col_a": 2.0, "col_b": None},
    ]


def test_melt_pivot_roundtrip_is_identity(pg_hook_delphi):
    d = [date(2025, 1, n) for n in range(1, 4)]
    wide_rows = [("A", d[0], 1.0, 10.0), ("A", d[1], None, 20.0), ("B", d[2], 3.0, None)]
    _write_wide(pg_hook_delphi, wide_rows)

    _run_melt(pg_hook_delphi)
    _run_pivot(pg_hook_delphi)

    orig = get_table_data(pg_hook_delphi, WIDE, "polars").sort(["geo_value", "time_value"])
    back = get_table_data(pg_hook_delphi, BACK, "polars").sort(["geo_value", "time_value"])
    assert orig.equals(back)


def test_rerun_is_idempotent(pg_hook_delphi):
    d = date(2025, 1, 1)
    _write_wide(pg_hook_delphi, [("A", d, 1.0, 2.0)])

    _run_melt(pg_hook_delphi)
    _run_melt(pg_hook_delphi)
    _run_pivot(pg_hook_delphi)
    _run_pivot(pg_hook_delphi)

    assert get_table_data(pg_hook_delphi, BACK, "polars").height == 1
