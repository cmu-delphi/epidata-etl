"""Real-postgres tests for nndss_geomapping: fill methods and values per geo.

Mini crosswalk, one county per state:

    county  state_name    state  hhs  census_region  population
    c1      New Jersey    nj     2    1              100
    c2      New York      ny     2    1              300
    c3      Puerto Rico   pr     2    0              50
    c4      Maine         me     1    1              200

New York is missing in the normalized data, so the aggregates that contain it
are filled with the population-weighted average of the present states.
"""

import polars as pl
import pytest

from dags.delphi_geomap.crosswalk_loading import build_crosswalk_aggregates
from dags.delphi_nndss.utils import constants as CONST
from dags.delphi_nndss.utils import nndss_tasks
from tests.conftest import create_postgres_table, get_table_data

CROSSWALK = "test_schema.mini_nndss_crosswalk"
NORMALIZED = "nndss_normalized_test"
LONG = "nndss_long_test"
TIME_VALUE = 202603


@pytest.fixture(autouse=True)
def _schema(monkeypatch, mocker, pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    monkeypatch.setattr(CONST, "PIPELINE_ID", "test_schema")
    monkeypatch.setattr(CONST, "GEOS", ["state", "hhs", "census_region"])
    mocker.patch.object(nndss_tasks, "PostgresHookDelphi", return_value=pg_hook_delphi)
    yield
    for table in [NORMALIZED, LONG, "nndss_geomap_staging_test"]:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{table}")
    for suffix in ["", "_pairs", "_geo_pop"]:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS {CROSSWALK}{suffix}")


@pytest.fixture
def geomapped(pg_hook_delphi, mock_context) -> dict[tuple[str, str], tuple[str, float]]:
    geo_cols = ["county", "state_name", "state", "hhs", "census_region"]
    pg_hook_delphi.write_polars_df_to_postgres(
        pl.DataFrame(
            {
                "county": ["c1", "c2", "c3", "c4"],
                "state_name": ["New Jersey", "New York", "Puerto Rico", "Maine"],
                "state": ["nj", "ny", "pr", "me"],
                "hhs": ["2", "2", "2", "1"],
                "census_region": ["1", "1", "0", "1"],
                "population": [100, 300, 50, 200],
            }
        ),
        CROSSWALK,
        dict.fromkeys(geo_cols, "text") | {"population": "int8"},
        mode="create",
    )
    build_crosswalk_aggregates(pg_hook_delphi, CROSSWALK, geo_cols)

    create_postgres_table(
        pg_hook_delphi,
        {"reporting_area": "TEXT", "signal": "TEXT", "time_value": "INTEGER", "cases": "NUMERIC"},
        f"test_schema.{NORMALIZED}",
    )
    pg_hook_delphi.insert_rows(
        f"test_schema.{NORMALIZED}",
        [("New Jersey", "Flu", TIME_VALUE, 10), ("Puerto Rico", "Flu", TIME_VALUE, 5), ("Maine", "Flu", TIME_VALUE, 4)],
        target_fields=["reporting_area", "signal", "time_value", "cases"],
    )
    create_postgres_table(pg_hook_delphi, CONST.LONG_TABLE_COLUMN_TYPES, f"test_schema.{LONG}")

    nndss_tasks.nndss_geomapping.function(
        normalized_table_name=NORMALIZED,
        long_table_name=LONG,
        table_prefix="nndss",
        file_ts="test",
        crosswalk_table_name=CROSSWALK,
        **mock_context,
    )
    long_table = get_table_data(pg_hook_delphi, f"test_schema.{LONG}", "polars")
    assert set(long_table["signal"]) == {"flu_cases"}
    assert set(long_table["time_value"]) == {TIME_VALUE}
    return {
        (row["geo_type"], row["geo_value"]): (row["fill_method"], row["value"])
        for row in long_table.iter_rows(named=True)
    }


def test_states_are_source_values(geomapped):
    states = {geo: value for geo, value in geomapped.items() if geo[0] == "state"}
    assert states == {
        ("state", "nj"): ("source", pytest.approx(10.0)),
        ("state", "pr"): ("source", pytest.approx(5.0)),
        ("state", "me"): ("source", pytest.approx(4.0)),
    }


def test_aggregates_fill_missing_states_with_the_average(geomapped):
    aggregates = {geo: value for geo, value in geomapped.items() if geo[0] != "state"}
    assert aggregates == {
        # (10 + 5) cases in 150 people, scaled to the 450 people of region 2.
        ("hhs", "2"): ("ave", pytest.approx(45.0)),
        ("hhs", "1"): ("ave", pytest.approx(4.0)),
        # (10 + 4) cases in 300 people, scaled to the 600 people of region 1.
        # Puerto Rico's sentinel census region '0' is not published.
        ("census_region", "1"): ("ave", pytest.approx(28.0)),
    }
