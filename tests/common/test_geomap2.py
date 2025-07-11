from datetime import date, datetime, timezone
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from jinja2 import Template
# TODO: Maybe we try fuzzy testing.
# from hypothesis import given, settings
# from polars.testing.parametric import column, dataframes

from common.utils.data_loading import check_schema, sql_to_polars_schema
from common.utils.geomap2 import CrosswalkManager

np.random.seed(38247)
DATA_PATH_FULL = Path("tests/data/full/geomap/")
DATA_PATH_SAMPLE = Path("tests/data/sample/geomap/")


# TODO: test cases to cover for synthetic data/crosswalk:
#   - data is missing from geos
#   - data is NA on some geos
#   - data include nonexistent geos
#   - effective weights are summed correctly, regardless of . test using data
#       which is 1 in exactly one region.
#   - grouping by time is effective
#   - grouping by other keys is effective
#   - data type issues
#   - what happens if the total population is zero (seems impossible)
# should probably also have real data tests to insure validity there
#   - unweighted case the total mass is preserved
# related: we should have validity checks that make sure the crosswalks we're
# adding make sense; that'd be a check in the geomapper pipeline


def print_polars_df(df: pl.DataFrame):
    with pl.Config() as cfg:
        cfg.set_tbl_cols(80)
        print(df)


@pytest.fixture
def crosswalk_full_df():
    """Geomapper crosswalk for all states on 2020-01-01."""
    if not Path(DATA_PATH_FULL / "geomapper_crosswalk_20200101.parquet").exists():
        pytest.skip("Crosswalk 20200101 data not found")
    crosswalk_full = pl.read_parquet(DATA_PATH_FULL / "geomapper_crosswalk_20200101.parquet")
    return crosswalk_full


@pytest.fixture
def crosswalk_subset_df():
    """Geomapper crosswalk for Arizona on 2020-01-01."""
    if not Path(DATA_PATH_SAMPLE / "geomapper_crosswalk_20200101_az.csv").exists():
        pytest.skip("Crosswalk 20200101 data not found")
    crosswalk_subset = pl.read_csv(DATA_PATH_SAMPLE / "geomapper_crosswalk_20200101_az.csv")
    return crosswalk_subset


@pytest.fixture
def zip_values(crosswalk_subset_df: pl.DataFrame):
    """Zip values."""
    return crosswalk_subset_df.unique("zip").select("zip")


@pytest.fixture
def dataset_state_extra_key(crosswalk_subset_df: pl.DataFrame):
    """Dataset with an extra key."""
    return (
        crosswalk_subset_df.unique("state_abbr")
        .select("state_abbr")
        .join(pl.DataFrame({"time_value": pl.date_range(date(2025, 1, 1), date(2025, 3, 1), eager=True)}), how="cross")
    )


@pytest.fixture
def dataset_zip_missing_state(crosswalk_subset_df: pl.DataFrame):
    """Dataset at the zip level, but missing `al`."""
    crosswalk_subset_df.with_columns(
        time_value=pl.date(2025, 1, 1),
        data_float=pl.lit(np.random.rand(zip_values.height)),
        data_int=pl.lit(np.random.randint(zip_values.height)),
    )
    zip_df = dataframes(
        [
            column("zip", dtype=pl.String),
            column("time_value", dtype=pl.Date),
        ],
        min_size=zip_values.height,
        max_size=zip_values.height,
    ).map(lambda df: df.with_columns(zip_values))
    # zip_df.
    zip_df.example()
    zip_values.with_columns()
    zip_df.example()
    (zip_values)
    ex_data = zip_.unique("zip").filter(pl.col("state_abbr") != "al").select("zip")
    return ex_data


@pytest.fixture
def test_df():
    test_file_path = DATA_PATH_SAMPLE / "covidcast_data.csv"

    if not test_file_path.exists():
        pytest.skip("Test file not found")

    # Load the data.
    schema_types = {
        "signal": "varchar(100)",
        "geo_value": "varchar(40)",
        "time_value": "date",
        "value": "float8",
    }
    check_schema(schema_types)
    df = pl.read_csv(test_file_path, schema=sql_to_polars_schema(schema_types))

    return df, schema_types


def render_sql(sql: str, params: dict) -> str:
    template = Template(sql)
    return template.render({"params": params})


# These tests will assume you have run the delphi_geomap2 DAG at least once.
# This way, the crosswalk table will exist.
class TestGeomap2:
    def test_crosswalk_manager_basic(self, pg_hook_delphi):
        # Test the basic crosswalk manager functionality:
        # - Get the latest version.
        # - Get the version for a specific date.
        # - Get the crosswalk data.
        # - Get the crosswalk data for a specific date.

        # Get the manager.
        crosswalk_manager = CrosswalkManager(pg_hook_delphi, "geomap")

        if not Path("tests/data/full/geomap/geomapper_crosswalk_20190101.parquet").exists():
            pytest.skip("Crosswalk 20190101 data not found")
        date_1 = datetime(2019, 1, 1, tzinfo=timezone.utc)
        version_1 = crosswalk_manager.get_version_id_for_date(date_1)
        out_date_1 = crosswalk_manager.get_version_date_by_id(version_1)
        assert out_date_1.date() == date_1.date()

        if not Path("tests/data/full/geomap/geomapper_crosswalk_20200101.parquet").exists():
            pytest.skip("Crosswalk 20200101 data not found")
        date_2 = datetime(2020, 1, 1, tzinfo=timezone.utc)
        version_2 = crosswalk_manager.get_version_id_for_date(date_2)
        out_date_2 = crosswalk_manager.get_version_date_by_id(version_2)
        assert out_date_2.date() == date_2.date()

        if not Path("tests/data/full/geomap/geomapper_crosswalk_20250626.parquet").exists():
            pytest.skip("Crosswalk 20250626 data not found")
        date_3 = date(2025, 6, 26)
        latest_version = crosswalk_manager.get_latest_version()
        out_date_latest = crosswalk_manager.get_version_date_by_id(latest_version)
        assert out_date_latest.date() == date_3

        # Get the crosswalk data.
        crosswalk = crosswalk_manager.get_crosswalk_data(datetime.now())

        # Check that the crosswalk is not empty.
        print(crosswalk)
        assert False

    def test_replace_geocode(self, pg_hook_delphi, test_df):
        # Load the data to postgres.
        df, schema_types = test_df
        pg_hook_delphi.write_polars_df_to_postgres(
            df,
            "test_geomap2.covidcast_data",
            schema_types,
            "postgres_default",
            mode="append",
        )

        # Check that the data was loaded and equals the original data.
        df_loaded = pg_hook_delphi.get_df("test_geomap2.covidcast_data", df_type="polars")
        assert df.equals(df_loaded)

        # TODO: Invoke replace_geocode.
