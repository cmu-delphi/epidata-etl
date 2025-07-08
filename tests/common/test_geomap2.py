from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from common.utils.data_loading import check_schema, sql_to_polars_schema
from common.utils.geomap2 import CrosswalkManager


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

        # Get the latest version.
        latest_version = crosswalk_manager.get_latest_version()

        # Get the version for a specific date.
        version_1 = crosswalk_manager.get_version_for_date(datetime(2019, 1, 5, tzinfo=timezone.utc))
        version_2 = crosswalk_manager.get_version_for_date(datetime(2020, 1, 5, tzinfo=timezone.utc))
        print(version_1, version_2, latest_version)
        assert version_1 < version_2 < latest_version

        # # Get the crosswalk data.
        # crosswalk = crosswalk_manager.get_crosswalk_data(datetime.now())

        # # Check that the crosswalk is not empty.
        # assert not crosswalk.empty

        # # Check that the crosswalk is not empty.
        # assert not crosswalk.empty


    def test_replace_geocode(self, pg_hook_delphi):
        test_file_path = Path(__file__).parent.parent / "data" / "sample" / "geomap" / "covidcast_data.csv"

        # Load the data.
        df = pl.read_csv(test_file_path)
        schema_types = {
            "signal": "varchar(100)",
            "geo_value": "varchar(40)",
            "time_value": "date",
            "value": "float8",
        }
        check_schema(schema_types)
        print(sql_to_polars_schema(schema_types))

        # Load the data.
        pg_hook_delphi.write_polars_df_to_postgres(df, "test_geomap2.covidcast_data", schema_types, mode="append")

        # Check that the data was loaded and equals the original data.
        df2 = pg_hook_delphi.get_df("SELECT * FROM test_geomap2.covidcast_data")
        assert df.equals(df2)
