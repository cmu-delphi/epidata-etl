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

# Schema for the sample crosswalk CSV. Each per-version crosswalk is now free
# to carry its own columns/types; in production this dict is derived from the
# parquet header at load time. For tests we hardcode the schema of the sample
# CSV so we don't need a parquet round-trip.
SAMPLE_CROSSWALK_SCHEMA: dict[str, str] = {
    "county": "text",
    "zip": "text",
    "state": "text",
    "state_name": "text",
    "state_num": "text",
    "msa": "text",
    "hrr": "text",
    "hsa_dha": "text",
    "hsa_nci": "text",
    "hhs": "text",
    "nation": "text",
    "county_name": "text",
    "zip_name": "text",
    "msa_name": "text",
    "hsa_dha_name": "text",
    "hsa_nci_name": "text",
    "hrr_name": "text",
    "population": "bigint",
}


@pytest.fixture
def load_reduced_crosswalk_df(pg_hook_delphi):
    """Geomapper crosswalk for all states on 2020-01-01."""
    from dags.delphi_geomap.crosswalk_loading import build_crosswalk_aggregates, init_crosswalk_schema, insert_crosswalk_version

    if not Path(GEOMAP_DATA_SAMPLE_ROOT / "geomapper_crosswalk_20200101_az.csv").exists():
        pytest.skip("Crosswalk 20200101 data not found")

    df = pl.read_csv(GEOMAP_DATA_SAMPLE_ROOT / "geomapper_crosswalk_20200101_az.csv", infer_schema=False)

    # init resets the crosswalk_* tables, so it must run before the raw load
    # table is written — otherwise the table we just created gets dropped out
    # from under us (mirrors the DAG's _db_init -> load -> register order).
    # test_schema itself is created by the pg_hook_delphi fixture.
    init_crosswalk_schema(pg_hook_delphi, "test_schema")
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        "test_schema.crosswalk_raw_20200101",
        schema_types=SAMPLE_CROSSWALK_SCHEMA,
        mode="create",
    )

    insert_crosswalk_version(
        pg_hook=pg_hook_delphi,
        schema_name="test_schema",
        version_id="20200101",
        source_file="geomapper_crosswalk_20200101_az.csv",
        source_file_etag="1234567890",
        load_table_name="test_schema.crosswalk_raw_20200101",
        created_timestamp=datetime(2020, 1, 1, tzinfo=timezone.utc),
        table_schema=SAMPLE_CROSSWALK_SCHEMA,
    )
    geo_cols = [col for col in SAMPLE_CROSSWALK_SCHEMA if col != "population"]
    build_crosswalk_aggregates(pg_hook_delphi, "test_schema.crosswalk_20200101", geo_cols)
    yield
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.crosswalk_20200101_pairs")
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.crosswalk_20200101_geo_pop")
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.crosswalk_20200101")
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.crosswalk_versions")


def test_fixture_load_reduced_crosswalk_df(pg_hook_delphi, load_reduced_crosswalk_df):
    """Test that the fixture loads the crosswalk data correctly."""
    df = get_table_data_query(pg_hook_delphi, "SELECT * FROM test_schema.crosswalk_20200101", "polars")
    assert len(df) > 0


def get_crosswalk_data(
    pg_hook: PostgresHook, table_name: str, output_type: Literal["polars", "records"]
) -> pl.DataFrame | list[tuple] | pd.DataFrame:
    """Get the crosswalk data from a per-version crosswalk table."""
    return get_table_data_query(pg_hook, f"SELECT * FROM {table_name};", output_type)
