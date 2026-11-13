"""Real-postgres tests for parse_wval_table.sql and parse_aux_data.sql in include/sql/nwss_wval."""

from datetime import date

import polars as pl
import pytest

from dags.delphi_nwss_wval.utils import constants as CONST
from tests.conftest import CONSTS, create_postgres_table, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "nwss_wval" / "parse_wval_table.sql"
RAW = f"raw_wval__{CONSTS.DEFAULT_DS_NODASH}"
LONG = f"long_wval__{CONSTS.DEFAULT_DS_NODASH}"
AUX = f"aux_wval__{CONSTS.DEFAULT_DS_NODASH}"
AUX_SQL = CONSTS.SQL_ROOT / "nwss_wval" / "parse_aux_data.sql"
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
AUX_PARAMS = {
    "params": {
        "pipeline_id": "test_schema",
        "to_table_name": AUX,
        "from_table_name": RAW,
        "site_id_prefix": CONST.SITE_ID_PREFIX,
        "pathogen_signal_map": CONST.PATHOGEN_SIGNAL_MAP,
    }
}
RAW_COLUMNS = [
    "site",
    "pathogen_target",
    "week_end",
    "site_wval",
    "site_wval_category",
    "state_territory",
    "counties_served",
    "population_served",
    "source",
    "date_included_in_wval",
]
SITE_METADATA = ("Virginia", "Montgomery, Pulaski, Radford", "30000", "CDC_Verily, WastewaterSCAN", "2022-10-21")


@pytest.fixture(autouse=True)
def _tables(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    create_postgres_table(pg_hook_delphi, dict.fromkeys(RAW_COLUMNS, "TEXT"), f"test_schema.{RAW}")
    create_postgres_table(pg_hook_delphi, CONST.LONG_TABLE_COLUMNS, f"test_schema.{LONG}")
    create_postgres_table(pg_hook_delphi, CONST.AUX_DATA_COLUMNS, f"test_schema.{AUX}")
    yield
    for table in [RAW, LONG, AUX]:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{table}")


def _insert_raw(pg_hook, rows):
    pg_hook.insert_rows(f"test_schema.{RAW}", [(*row, *SITE_METADATA) for row in rows], target_fields=RAW_COLUMNS)


def test_maps_raw_row_to_long_row(pg_hook_delphi):
    _insert_raw(pg_hook_delphi, [("ID:4", "SARS-CoV-2", "2026-10-10", "9.44", "Very High")])

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    out = get_table_data(pg_hook_delphi, f"test_schema.{LONG}", "polars")
    assert out.to_dicts() == [
        {
            "signal": "covid",
            "geo_type": "sewershed",
            "geo_value": "4",
            "fill_method": "source",
            "delphi_derived": False,
            "time_value": date(2026, 10, 10),
            "value": pytest.approx(9.44),
        }
    ]


def test_every_mapped_pathogen_gets_a_signal(pg_hook_delphi):
    _insert_raw(
        pg_hook_delphi,
        [("ID:4", pathogen, "2026-10-10", "1.0", "Low") for pathogen in CONST.PATHOGEN_SIGNAL_MAP],
    )

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    out = get_table_data(pg_hook_delphi, f"test_schema.{LONG}", "polars")
    assert sorted(out["signal"]) == sorted(f"{disease}" for disease in CONST.PATHOGEN_SIGNAL_MAP.values())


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
    assert out.select(pl.col("signal")).to_series().to_list() == ["rsv"]


def test_maps_raw_row_to_aux_row(pg_hook_delphi):
    _insert_raw(pg_hook_delphi, [("ID:4", "SARS-CoV-2", "2026-10-10", "9.44", "Very High")])

    run_sql_file(pg_hook_delphi, AUX_SQL, AUX_PARAMS)

    out = get_table_data(pg_hook_delphi, f"test_schema.{AUX}", "polars")
    assert out.to_dicts() == [
        {
            "signal": "covid",
            "geo_value": "4",
            "time_value": date(2026, 10, 10),
            "state_territory": "Virginia",
            "counties_served": "Montgomery, Pulaski, Radford",
            "population_served": 30000.0,
            "source": "CDC_Verily, WastewaterSCAN",
            "date_included_in_wval": date(2022, 10, 21),
            "wval_category": "very high",
        }
    ]


def test_aux_and_long_rows_share_their_key(pg_hook_delphi):
    _insert_raw(
        pg_hook_delphi,
        [
            ("ID:4", "SARS-CoV-2", "2026-10-10", "1.0", "Low"),
            ("ID:4", "RSV", "2026-10-10", "2.0", "Low"),
            ("ID:7", "Influenza A virus", "2026-10-03", "3.0", "Low"),
            ("ID:7", "Measles virus", "2026-10-03", "4.0", "Low"),
        ],
    )

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    run_sql_file(pg_hook_delphi, AUX_SQL, AUX_PARAMS)

    key = ["signal", "geo_value", "time_value"]
    long_keys = get_table_data(pg_hook_delphi, f"test_schema.{LONG}", "polars").select(key).sort(key)
    aux_keys = get_table_data(pg_hook_delphi, f"test_schema.{AUX}", "polars").select(key).sort(key)
    assert aux_keys.equals(long_keys)
    assert aux_keys.height == 3
