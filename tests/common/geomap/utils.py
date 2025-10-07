from pathlib import Path
from typing import Literal

import numpy as np
import pandas as pd
import polars as pl
import pytest
from airflow.models.baseoperator import BaseOperator
from airflow.models.param import ParamsDict
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.context import Context
from dags.common.utils.data_loading import sql_to_polars_schema
from jinja2 import Template
from tests.conftest import CONSTS, get_table_data_query

GEOMAP_SQL_ROOT = CONSTS.SQL_ROOT / "common" / "geomap"
CROSSWALK_SQL_ROOT = CONSTS.SQL_ROOT / "geo_crosswalk_manager"
GEOMAP_DATA_SAMPLE_ROOT = CONSTS.DATA_PATH_SAMPLE / "geomap"
GEOMAP_DATA_FULL_ROOT = CONSTS.DATA_PATH_FULL / "geomap"

np.random.seed(38247)


def render_template(op: BaseOperator | None, path: Path, sql: str, params: dict) -> str:
    # If the sql is a file, read it.
    if sql.endswith(".sql"):
        with open(path / sql, "r") as f:
            sql = f.read()
    # Use the operator's render_template if it exists.
    if op is not None:
        context = Context(params=ParamsDict(params), ds_nodash=CONSTS.DEFAULT_DS_NODASH, ds=CONSTS.DEFAULT_DS)
        return op.render_template(sql, context)
    # Else, just render the template ourselves.
    template = Template(sql)
    return template.render({"params": params})

def render_twice(op: BaseOperator | None, path: Path, sql: str, params: dict):
    first_render_sql = render_template(op=op, path=path, sql=sql, params=params)
    return render_template(op=op, path=path, sql=first_render_sql, params=params)


@pytest.fixture
def backup_airflow_home():
    """Backup Airflow home."""
    import os
    backup_airflow_home = os.environ["AIRFLOW_HOME"]
    os.environ["AIRFLOW_HOME"] = str(CONSTS.PROJ_DIR)
    yield
    os.environ["AIRFLOW_HOME"] = backup_airflow_home


def run_geomap_operator(geo, context):
    """Template and then execute.

    We can't just run execute, and it's best if we avoid actually running the
    DAG, since that both needs a local DAG instance and ends up polluting the
    namespace with tests.
    """
    geo.sql = render_twice(geo, GEOMAP_SQL_ROOT, geo.raw_sql, geo.params)
    geo.execute(context)


def print_polars_df(df: pl.DataFrame):
    with pl.Config() as cfg:
        cfg.set_tbl_cols(80)
        print(df)


@pytest.fixture
def load_reduced_crosswalk_df(pg_hook_delphi, backup_airflow_home):
    """Geomapper crosswalk for all states on 2020-01-01."""
    from dags.delphi_geomap.constants import GeoCrosswalkConstants
    DAG_CONSTANTS = GeoCrosswalkConstants()

    if not Path(GEOMAP_DATA_SAMPLE_ROOT / "geomapper_crosswalk_20200101_az.csv").exists():
        pytest.skip("Crosswalk 20200101 data not found")

    schema_types = DAG_CONSTANTS.RAW_LOAD_SCHEMA_DB
    polars_schema = sql_to_polars_schema(schema_types)
    # Read the reduced crosswalk.
    df = pl.read_csv(GEOMAP_DATA_SAMPLE_ROOT / "geomapper_crosswalk_20200101_az.csv", schema_overrides=polars_schema)
    # Write to a load table first.
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        "test_schema.geomapper_crosswalk_20200101_load",
        schema_types,
        "create",
    )
    # Imitating geo_crosswalk_manager.py:
    # 0. Create the schema and tables.
    templated_sql = render_twice(
        None,
        CROSSWALK_SQL_ROOT,
        "geo_crosswalk_manager_init.sql",
        {
            "schema_name": "test_schema",
            "geo_cols": {k: v for k, v in DAG_CONSTANTS.RAW_LOAD_SCHEMA_DB.items() if k != "population"}
        }
    )
    pg_hook_delphi.run(templated_sql)
    # 1. Create a new version row.
    pg_hook_delphi.run("""
        INSERT INTO
            test_schema.crosswalk_versions (version_id, source_file, source_file_etag, created_timestamp)
        VALUES ('20200101', 'geomapper_crosswalk_20200101_az.csv', '1234567890', '2020-01-01');
    """)
    # 2. Copy raw → versioned table.
    pg_hook_delphi.run("""
        INSERT INTO
        test_schema.crosswalk_data (version_id, county, zip, state, state_name, state_num, msa,
                hrr, hsa, hhs, nation, county_name, zip_name,
                msa_name, hsa_name, hrr_name, population)
        SELECT '20200101', county, zip, state, state_name, state_num, msa,
                hrr, hsa, hhs, nation, county_name, zip_name,
                msa_name, hsa_name, hrr_name, population
        FROM test_schema.geomapper_crosswalk_20200101_load;
    """)
    # 3. Drop the load table.
    pg_hook_delphi.run("DROP TABLE test_schema.geomapper_crosswalk_20200101_load;")


def test_fixture_load_reduced_crosswalk_df(pg_hook_delphi, load_reduced_crosswalk_df):
    """Test that the fixture loads the crosswalk data correctly."""
    df = pg_hook_delphi.get_df("SELECT * FROM test_schema.crosswalk_data", df_type="polars")
    assert len(df) > 0


def get_crosswalk_data(
    pg_hook: PostgresHook, table_name: str, version_id: int, output_type: Literal["polars", "records"]
) -> pl.DataFrame | list[tuple] | pd.DataFrame:
    """Get the crosswalk data for a given version."""
    return get_table_data_query(pg_hook, f"SELECT * FROM {table_name} WHERE version_id = '{version_id}';", output_type)
