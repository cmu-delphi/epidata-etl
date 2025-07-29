"""Operator to geomap NHSN data."""

import pandas as pd
import polars as pl
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

from common.hooks.postgres_hook_delphi import PostgresHookDelphi
from common.utils.geomap import GeoMapper


class NHSNGeoMapOperator(BaseOperator):
    @apply_defaults
    def __init__(
        self,
        conn_id: str,
        from_geo_res: str,
        to_geo_res: str,
        source_table_name: str,
        *args,
        **kwargs,
    ):
        super(NHSNGeoMapOperator, self).__init__(*args, **kwargs)
        self.from_geo_res = from_geo_res
        self.to_geo_res = to_geo_res
        self.source_table_name = source_table_name
        self.conn_id = conn_id

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        pg_hook = PostgresHookDelphi(postgres_conn_id=self.conn_id)
        # Get the state data as a pandas dataframe
        source_df = pg_hook.get_df(
            f"""
            SELECT val,time_value,geo_id,geo_type
            FROM {self.source_table_name}
            WHERE geo_type = '{self.from_geo_res}'
            """,
            df_type="pandas",
        )
        self.log.info("Pandas source_df: %s", source_df)
        self.log.info("Pandas source_df columns: %s", source_df.columns)
        source_df["val"] = source_df["val"].astype(float)
        source_df["time_value"] = pd.to_datetime(source_df["time_value"])
        # Geomap the state data
        geomapped_df = self.geomap(source_df)
        # Convert to polars dataframe and write to postgres load table
        pl_df = pl.from_pandas(geomapped_df)
        self.log.info("Polars df: %s", pl_df)
        self.log.info("Polars schema: %s", pl_df.schema)
        pg_hook.run(
            f"""
            DROP TABLE IF EXISTS {self.source_table_name}_{self.to_geo_res}_load_table;
            CREATE TABLE {self.source_table_name}_{self.to_geo_res}_load_table (
                geo_type text,
                geo_id text,
                time_value timestamp,
                val float
            );
            """
        )
        pg_hook.write_polars_df_to_postgres(
            pl_df,
            f"{self.source_table_name}_{self.to_geo_res}_load_table",
            schema_types={"geo_type": "text", "geo_id": "text", "time_value": "timestamp", "val": "float"},
            mode="truncate",
        )
        # Insert the data into the main table
        pg_hook.run(
            f"""
            INSERT INTO {self.source_table_name} (geo_type, geo_id, time_value, val)
            SELECT geo_type, geo_id, time_value, val
            FROM {self.source_table_name}_{self.to_geo_res}_load_table;
            """
        )

    def geomap(self, df):
        geo_mapper = GeoMapper()
        # Rename columns to match geomap convention
        df.rename(columns={"geo_id": "state_id"}, inplace=True)

        # Direct state -> HHS is not implemented in geomap, so we do it manually.
        if self.to_geo_res == "hhs":
            df = geo_mapper.add_geocode(df, "state_id", "state_code", from_col="state_id", new_col="state_code")
            df_new = geo_mapper.replace_geocode(
                df,
                from_col="state_code",
                from_code="state_code",
                new_col="geo_id",
                new_code="hhs",
                date_col="time_value",
                data_cols=["val"],
            )
        elif self.to_geo_res == "hrr":
            raise NotImplementedError("HRR geomapping not implemented")
        else:
            df_new = geo_mapper.replace_geocode(
                df,
                from_col="state_id",
                from_code=self.from_geo_res,
                new_code=self.to_geo_res,
                date_col="time_value",
                data_cols=["val"],
                new_col="geo_id",
            )
        df_new["geo_type"] = self.to_geo_res

        self.log.info("Geomapped dataframe: %s", len(df_new))
        return df_new[["geo_type", "geo_id", "time_value", "val"]]
