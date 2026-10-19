"""Real-postgres tests for include/sql/common/sewershed/upsert_sewershed_population.sql.

delphi_nwss and delphi_nwss_wval both merge into the same table, in any order,
and backfills replay old files. The merge keeps the maximum (as_of,
population_served) per sewershed, so these tests check that the result is the
same for every order of the inputs.
"""

from datetime import date
from itertools import permutations

import pytest

from tests.conftest import CONSTS, create_postgres_table, run_sql_file

SQL = CONSTS.SQL_ROOT / "common" / "sewershed" / "upsert_sewershed_population.sql"
TABLE = "test_schema.sewershed_population_test"
SOURCE_COLUMNS = ["site", "obs_date", "population_served"]

# Site a: nwss is newer. Site b: same date, the larger value wins. Site c: only one source.
SOURCES = {
    "nwss": [("a", "2026-10-05", "12575"), ("b", "2026-10-10", "56967"), ("c", "2026-09-01", "3000")],
    "wval": [("a", "2026-09-12", "6000"), ("b", "2026-10-10", "90000")],
    "wval_backfill": [("a", "2025-01-04", "1000"), ("b", "2025-01-04", "500000")],
}
EXPECTED = {
    "a": (12575.0, date(2026, 10, 5)),
    "b": (90000.0, date(2026, 10, 10)),
    "c": (3000.0, date(2026, 9, 1)),
}


@pytest.fixture(autouse=True)
def _tables(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    for name, rows in SOURCES.items():
        create_postgres_table(pg_hook_delphi, dict.fromkeys(SOURCE_COLUMNS, "TEXT"), f"test_schema.pop_{name}")
        pg_hook_delphi.insert_rows(f"test_schema.pop_{name}", rows, target_fields=SOURCE_COLUMNS)
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {TABLE}")
    for name in SOURCES:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.pop_{name}")


def _upsert(pg_hook, name):
    run_sql_file(
        pg_hook,
        SQL,
        {
            "params": {
                "table_name": TABLE,
                "from_table": f"test_schema.pop_{name}",
                "site_expr": "site",
                "date_expr": "obs_date",
                "pop_expr": "population_served",
                "source": name,
            }
        },
    )


def _result(pg_hook):
    return {
        geo_value: (population_served, as_of)
        for geo_value, population_served, as_of in pg_hook.get_records(
            f"SELECT geo_value, population_served, as_of FROM {TABLE}"
        )
    }


@pytest.mark.parametrize("order", list(permutations(SOURCES)))
def test_result_does_not_depend_on_run_order(pg_hook_delphi, order):
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {TABLE}")
    for name in order:
        _upsert(pg_hook_delphi, name)

    assert _result(pg_hook_delphi) == EXPECTED


def test_records_which_source_won(pg_hook_delphi):
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {TABLE}")
    for name in SOURCES:
        _upsert(pg_hook_delphi, name)

    sources = dict(pg_hook_delphi.get_records(f"SELECT geo_value, source FROM {TABLE}"))
    assert sources == {"a": "nwss", "b": "wval", "c": "nwss"}


def test_ignores_non_positive_population(pg_hook_delphi):
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {TABLE}")
    pg_hook_delphi.insert_rows("test_schema.pop_nwss", [("d", "2026-10-11", "0")], target_fields=SOURCE_COLUMNS)

    _upsert(pg_hook_delphi, "nwss")

    assert "d" not in _result(pg_hook_delphi)
