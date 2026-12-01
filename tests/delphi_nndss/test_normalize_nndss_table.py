"""Real-postgres tests for include/sql/nndss/normalize_nndss_table.sql."""

import polars as pl
import pytest

from dags.delphi_nndss.utils import constants as CONST
from tests.conftest import CONSTS, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "nndss" / "normalize_nndss_table.sql"
RAW = "nndss_raw_test"
NORMALIZED = "nndss_normalized_test"
RAW_COLUMNS = ["states", "label", "year", "week", "m1", "m1_flag", "location1", "location2"]

# (states, label, week, m1, m1_flag). Region rows get location2 set; others get location1.
RAW_ROWS = [
    ("Maine", "flu", "3", "4", None),
    ("Maine", "flu", "4", None, "-"),
    ("Maine", "mumps", "3", None, "U"),
    ("Maine", "measles", "3", None, "N"),
    ("New York", "flu", "3", "140", None),
    ("New York City", "flu", "3", "115", None),
    ("New York", "mumps", "3", "2", None),
    ("New York City", "mumps", "3", None, "N"),
    ("New York", "measles", "3", None, "-"),
    ("New York City", "measles", "3", "5", None),
    ("Puerto Rico", "flu", "3", "9", None),
    ("Guam", "flu", "3", "1", None),
    ("New England", "flu", "3", "50", None),
]
REGIONS = {"New England"}


def _load_raw(pg_hook, rows, with_flag=True):
    records = [
        {
            "states": states,
            "label": label,
            "year": "2026",
            "week": week,
            "m1": m1,
            "m1_flag": flag,
            "location1": None if states in REGIONS else states,
            "location2": states if states in REGIONS else None,
        }
        for states, label, week, m1, flag in rows
    ]
    columns = RAW_COLUMNS if with_flag else [col for col in RAW_COLUMNS if col != "m1_flag"]
    pg_hook.write_polars_df_to_postgres(
        pl.DataFrame(records, schema=dict.fromkeys(RAW_COLUMNS, pl.String)).select(columns),
        f"test_schema.{RAW}",
        schema_types=dict.fromkeys(columns, "text"),
        mode="drop-create",
    )


def _normalize(pg_hook, with_flag=True) -> dict[tuple[str, str, int], float]:
    run_sql_file(
        pg_hook,
        SQL,
        {
            "params": {
                "source": "test_schema",
                "from_table_name": RAW,
                "to_table_name": NORMALIZED,
                "excluded_locations": tuple(CONST.EXCLUDED_LOCATIONS),
                "has_flag": with_flag,
            }
        },
    )
    normalized = get_table_data(pg_hook, f"test_schema.{NORMALIZED}", "polars")
    return {
        (row["reporting_area"], row["signal"], row["time_value"]): float(row["cases"])
        for row in normalized.iter_rows(named=True)
    }


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{RAW}; DROP TABLE IF EXISTS test_schema.{NORMALIZED};")


def test_normalized_values(pg_hook_delphi):
    _load_raw(pg_hook_delphi, RAW_ROWS)
    assert _normalize(pg_hook_delphi) == {
        ("Maine", "flu", 202603): 4.0,
        # '-' with no count: no reported cases.
        ("Maine", "flu", 202604): 0.0,
        # New York City is added to New York.
        ("New York", "flu", 202603): 255.0,
        ("New York", "measles", 202603): 5.0,
        # The New York City part is N, so only the present part is summed.
        ("New York", "mumps", 202603): 2.0,
        ("Puerto Rico", "flu", 202603): 9.0,
        # Not in the table: U and N counts, Guam (excluded), and New England
        # (a region rollup).
    }


def test_new_york_is_missing_only_if_both_parts_are_missing(pg_hook_delphi):
    _load_raw(
        pg_hook_delphi,
        [("New York", "mumps", "3", None, "U"), ("New York City", "mumps", "3", None, "N")],
    )
    assert _normalize(pg_hook_delphi) == {}


def test_without_flag_column_every_empty_count_is_missing(pg_hook_delphi):
    _load_raw(pg_hook_delphi, RAW_ROWS, with_flag=False)
    normalized = _normalize(pg_hook_delphi, with_flag=False)
    assert ("Maine", "flu", 202604) not in normalized
    assert normalized[("New York", "measles", 202603)] == 5.0
    assert normalized[("Maine", "flu", 202603)] == 4.0
