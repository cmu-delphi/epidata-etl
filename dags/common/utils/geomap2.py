"""Geomapper SQL version.

TODO:
- add_geocode
- replace_geocode
- double, triple, check timezone issues, as always
"""

from datetime import datetime, timezone

from airflow.providers.postgres.hooks.postgres import PostgresHook


class CrosswalkManager:
    def __init__(self, pg_hook: PostgresHook, schema_name: str):
        self.pg_hook = pg_hook
        self.schema_name = schema_name

    def get_version_for_date(self, date: datetime) -> str:
        """Get the version for backfill/historical data"""
        version = self.pg_hook.get_records(f"""
            SELECT version_id
            FROM {self.schema_name}.crosswalk_versions
            WHERE created_timestamp <= '{date}'
            ORDER BY created_timestamp DESC
            LIMIT 1;
        """)
        return version[0][0] if version else None

    def get_version_by_id(self, id: int) -> str:
        """Get the version for a given id"""
        version = self.pg_hook.get_records(f"""
            SELECT version_id FROM {self.schema_name}.crosswalk_versions WHERE version_id = '{id}';
        """)
        return version[0][0]

    def get_latest_version(self, tzinfo: timezone = timezone.utc):
        """For when you actually want latest"""
        return self.get_version_for_date(datetime.now(tzinfo))

    def get_crosswalk_data(self, timestamp: datetime):
        """The actual data retrieval"""
        max_timestamp = self.pg_hook.get_records(
            f"""SELECT MAX(created_timestamp) FROM {self.schema_name}.crosswalk_versions WHERE created_timestamp <= '{timestamp}';"""
        )[0][0]
        most_recent_table = self.pg_hook.get_records(
            f"""SELECT table_name FROM {self.schema_name}.crosswalk_versions WHERE created_timestamp = '{max_timestamp}';"""
        )[0][0]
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

    def add_geocode_column(
        self,
        from_table_name: str,
        to_table_name: str,
        from_code: str,
        to_code: str,
        from_col: str,
        to_col: str,
        date_col: str,
    ):
        """Add a geocode column to a table."""
        ...

    def replace_geocode(
        self,
        from_table_name: str,
        to_table_name: str,
        from_code: str,
        to_code: str,
        from_col: str,
        to_col: str,
        date_col: str,
    ):
        """Replace a geocode in a table with a new geocode."""
        ...
