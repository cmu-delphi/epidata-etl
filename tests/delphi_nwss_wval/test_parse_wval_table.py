"""Real-postgres tests for include/sql/nwss_wval/parse_wval_table.sql."""

from datetime import date

import polars as pl
import pytest

from dags.delphi_nwss_wval.utils import constants as CONST
from tests.conftest import CONSTS, create_postgres_table, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "nwss_wval" / "parse_wval_table.sql"
RAW = f"raw_wval__{CONSTS.DEFAULT_DS_NODASH}"
LONG = f"long_wval__{CONSTS.DEFAULT_DS_NODASH}"
PARAMS = {
    "params": {
        "pipeline_id": "test_schema",
        "to_table_name": LONG,
        "from_table_name": RAW,
        "geo_type": CONST.GEO_TYPE,
        "site_id_prefix": CONST.SITE_ID_PREFIX,
        "pathogen_signal_map": CONST.PATHOGEN_SIGNAL_MAP,
    }
}
RAW_COLUMNS = ["site", "pathogen_target", "week_end", "site_wval", "site_wval_category"]


@pytest.fixture(autouse=True)
def _tables(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    create_postgres_table(pg_hook_delphi, dict.fromkeys(RAW_COLUMNS, "TEXT"), f"test_schema.{RAW}")
    create_postgres_table(pg_hook_delphi, CONST.LONG_TABLE_COLUMNS, f"test_schema.{LONG}")
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{RAW}; DROP TABLE IF EXISTS test_schema.{LONG};")


def _insert_raw(pg_hook, rows):
    pg_hook.insert_rows(f"test_schema.{RAW}", rows, target_fields=RAW_COLUMNS)


def test_maps_raw_row_to_long_row(pg_hook_delphi):
    _insert_raw(pg_hook_delphi, [("ID:4", "SARS-CoV-2", "2026-10-10", "9.44", "Very High")])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    out = get_table_data(pg_hook_delphi, f"test_schema.{LONG}", "polars")
    assert out.to_dicts() == [
        {
            "signal": "covid_wval",
            "geo_type": "sewershed",
            "geo_value": "4",
            "fill_method": "source",
            "time_value": date(2026, 10, 10),
            "value": pytest.approx(9.44),
            "wval_category": "very high",
        }
    ]


def test_every_mapped_pathogen_gets_a_signal(pg_hook_delphi):
    _insert_raw(
        pg_hook_delphi,
        [("ID:4", pathogen, "2026-10-10", "1.0", "Low") for pathogen in CONST.PATHOGEN_SIGNAL_MAP],
    )

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    out = get_table_data(pg_hook_delphi, f"test_schema.{LONG}", "polars")
    assert sorted(out["signal"]) == sorted(f"{disease}_wval" for disease in CONST.PATHOGEN_SIGNAL_MAP.values())


def test_drops_unmapped_pathogen(pg_hook_delphi):
    _insert_raw(
        pg_hook_delphi,
        [
            ("ID:4", "RSV", "2026-10-10", "1.0", "Low"),
            ("ID:4", "Measles virus", "2026-10-10", "1.0", "Low"),
        ],
    )

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    out = get_table_data(pg_hook_delphi, f"test_schema.{LONG}", "polars")
    assert out.select(pl.col("signal")).to_series().to_list() == ["rsv_wval"]
