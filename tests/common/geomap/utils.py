from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import pandas as pd
import polars as pl
import pytest
from airflow.providers.postgres.hooks.postgres import PostgresHook
from tests.conftest import CONSTS, get_table_data_query

GEOMAP_DATA_SAMPLE_ROOT = CONSTS.DATA_PATH_SAMPLE / "geomap"
GEOMAP_DATA_FULL_ROOT = CONSTS.DATA_PATH_FULL / "geomap"


@pytest.fixture
def load_reduced_crosswalk_df(pg_hook_delphi):
    """Geomapper crosswalk for all states on 2020-01-01."""
    from dags.delphi_geomap.constants import GeoCrosswalkConstants
    from dags.delphi_geomap.crosswalk_loading import init_crosswalk_schema, insert_crosswalk_version

    DAG_CONSTANTS = GeoCrosswalkConstants()

    if not Path(GEOMAP_DATA_SAMPLE_ROOT / "geomapper_crosswalk_20200101_az.csv").exists():
        pytest.skip("Crosswalk 20200101 data not found")

    df = pl.read_csv(GEOMAP_DATA_SAMPLE_ROOT / "geomapper_crosswalk_20200101_az.csv", infer_schema=False)
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        "test_schema.crosswalk_raw_20200101",
        schema_types=DAG_CONSTANTS.RAW_LOAD_SCHEMA_DB,
        mode="create",
    )

    geo_cols = {k: v for k, v in DAG_CONSTANTS.RAW_LOAD_SCHEMA_DB.items() if k != "population"}
    init_crosswalk_schema(pg_hook_delphi, "test_schema", geo_cols)
    insert_crosswalk_version(
        pg_hook=pg_hook_delphi,
        schema_name="test_schema",
        version_id="20200101",
        source_file="geomapper_crosswalk_20200101_az.csv",
        source_file_etag="1234567890",
        load_table_name="test_schema.crosswalk_raw_20200101",
        created_timestamp=datetime(2020, 1, 1, tzinfo=timezone.utc),
        columns=DAG_CONSTANTS.RAW_LOAD_SCHEMA_DB,
    )
    yield
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.crosswalk_data")
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.crosswalk_versions")


def test_fixture_load_reduced_crosswalk_df(pg_hook_delphi, load_reduced_crosswalk_df):
    """Test that the fixture loads the crosswalk data correctly."""
    df = get_table_data_query(pg_hook_delphi, "SELECT * FROM test_schema.crosswalk_data", "polars")
    assert len(df) > 0


def get_crosswalk_data(
    pg_hook: PostgresHook, table_name: str, version_id: int, output_type: Literal["polars", "records"]
) -> pl.DataFrame | list[tuple] | pd.DataFrame:
    """Get the crosswalk data for a given version."""
    return get_table_data_query(pg_hook, f"SELECT * FROM {table_name} WHERE version_id = '{version_id}';", output_type)
