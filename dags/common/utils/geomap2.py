"""Geomapper SQL version.

TODO:
- add_geocode
- replace_geocode
- double, triple, check timezone issues, as always
"""

from datetime import datetime, timezone

import polars as pl
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


class CrosswalkManager:
    def __init__(self, pg_hook: DbApiHook, schema_name: str):
        self.pg_hook = pg_hook
        self.schema_name = schema_name

    def get_version_id_for_date(self, date: datetime) -> str | None:
        """Get the version for backfill/historical data"""
        version = self.pg_hook.get_records(f"""
            SELECT version_id
            FROM {self.schema_name}.crosswalk_versions
            WHERE created_timestamp <= '{date}'
            ORDER BY created_timestamp DESC
            LIMIT 1;
        """)
        return version[0][0] if version else None

    def get_version_date_by_id(self, id: int) -> str | None:
        """Get the version for a given id"""
        version = self.pg_hook.get_records(f"""
            SELECT created_timestamp FROM {self.schema_name}.crosswalk_versions WHERE version_id = '{id}';
        """)
        return version[0][0] if version else None

    def get_latest_version(self, tzinfo: timezone = timezone.utc):
        """For when you actually want latest"""
        return self.get_version_id_for_date(datetime.now(tzinfo))

    def get_crosswalk_data(self, timestamp: datetime) -> pl.DataFrame:
        """The actual data retrieval"""
        max_timestamp = self.pg_hook.get_records(
            f"""SELECT MAX(created_timestamp) FROM {self.schema_name}.crosswalk_versions WHERE created_timestamp <= '{timestamp}';"""
        )[0][0]
        most_recent_table = self.pg_hook.get_df(
            f"""SELECT * FROM {self.schema_name}.crosswalk_versions WHERE created_timestamp = '{max_timestamp}';""",
            df_type="polars",
        )
        return most_recent_table


class GeoMapper2:
    def __init__(self, crosswalk_version: str, db_conn_id: str, db_schema_name: str):
        self.crosswalk_version = crosswalk_version
        self.db_conn_id = db_conn_id
        self.db_schema_name = db_schema_name
        self.pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
        self.crosswalk_manager = CrosswalkManager(db_conn_id=db_conn_id, schema_name=db_schema_name)

    def get_crosswalk_data(self):
        return self.crosswalk_manager.get_crosswalk_data(self.crosswalk_version)

    def replace_geocode_weighted(
        self,
        from_table_name: str,
        to_table_name: str,
        from_code: str,
        to_code: str,
        non_mapped_cols: list[str],
        geo_col: str,
        data_cols: list[str],
        to_cols: None | list[str] = None,
    ):
        """Replace a geocode in a table with a new geocode from the crosswalk table."""
        if to_cols is None:
            to_cols = data_cols
        to_cols_str = ", ".join(to_cols)
        data_cols_str = ", ".join(data_cols)
        non_mapped_cols_str = ", ".join(non_mapped_cols)
        self.pg_hook.run("map_unweighted.sql")
        ...
