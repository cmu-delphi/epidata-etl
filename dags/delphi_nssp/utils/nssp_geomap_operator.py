from typing import List, Union

import pandas as pd
import us
from airflow.providers.openlineage.extractors import OperatorLineage
from psycopg2.extras import execute_values
from airflow.models import BaseOperator, TaskInstance
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.decorators import apply_defaults
from openlineage.client.event_v2 import Dataset

from common.utils.geomap import GeoMapper
from delphi_nssp.utils.constants import ALL_COLUMNS_PANDAS


class NSSPGeoMapOperator(BaseOperator):
    template_ext = (".sql")
    template_fields = ("ddl_sql")
    @apply_defaults
    def __init__(self, geo_res:str,
                 conn_id: str,
                 geo_columns: Union[str, List[str]],
                 source_table_name: str,
                 source_columns: List[str],
                 signal_columns: List[str],
                 ddl_sql: str,
                 params: dict = None,
                 *args, **kwargs):
        super(NSSPGeoMapOperator, self).__init__(*args, **kwargs)
        self.geo_res = geo_res
        self.geo_columns = geo_columns
        self.source_table_name = source_table_name
        self.signal_columns = signal_columns
        self.conn_id = conn_id
        self.source_columns = source_columns
        self.ddl_sql = ddl_sql
        self.params = params

    def execute(self, context):
        pg_hook = PostgresHook(postgres_conn_id=self.conn_id)
        filter_sql = self.build_filter_query(context)
        results = pg_hook.get_records(filter_sql)
        filtered_df = pd.DataFrame(results, columns=self.source_columns)
        filtered_df = filtered_df.astype(ALL_COLUMNS_PANDAS)
        self.log.info(f"filtered df: {len(filtered_df)}")
        if not filtered_df.empty:
            geomapped_df = self.geomap(filtered_df)
            self.insert_into_table(context, pg_hook, geomapped_df)

    def build_filter_query(self, context):
        base_sql = f"""
            select { ", ".join(self.source_columns) }
            from { self.source_table_name }_{ context['ds_nodash'] }
        """
        filter_query = ";"
        if self.geo_res == "nation":
            filter_query = "where geography = 'United States';"

        elif self.geo_res == "state":
            filter_query = f"""
            where  {self.geo_columns[0]} != 'United States' and
                  {self.geo_columns[2]} = 'All'
                   ;
            """
        elif self.geo_res == "hhs":
            filter_query = f"""
            where  {self.geo_columns[0]} != 'United States' and
                  {self.geo_columns[2]} = 'All'
                   ;
            """

        elif self.geo_res == "county":
            filter_query = f""" where  {self.geo_columns[2]} != 'All';"""

        sql = base_sql + filter_query
        self.log.info('Filtering query %s', sql)

        return sql

    def geomap(self, df):
        geo_mapper = GeoMapper()
        prev_time_col = df.select_dtypes(include=['datetime']).columns.tolist()[0]
        df.rename(columns={prev_time_col: 'timestamp'}, inplace=True)
        time_col = "timestamp"

        if self.geo_res == "nation":
            df = df[df[self.geo_columns[0]] == "United States"]
            df.rename(columns={self.geo_columns[0]: "geo_id"}, inplace=True)
        elif self.geo_res == "state":
            df["geo_id"] = df["geography"].apply(
                lambda x: us.states.lookup(x).abbr.lower() if us.states.lookup(x) else "dc"
            )
        elif self.geo_res == "hrr":
            df_lst = []
            for signal_column in self.signal_columns:

                partial_df = df[[self.geo_columns[1], time_col, signal_column]]
                partial_df = geo_mapper.replace_geocode(partial_df, from_code=self.geo_columns[1], new_code="hrr", date_col=time_col)
                df_lst.append(partial_df)
            pd.concat(df_lst, axis=0, ignore_index=True)
            df.rename(columns={"hrr": "geo_id"}, inplace=True)

        # need to be weighted
        elif self.geo_res == "hhs":
            source_geo = self.geo_columns[0]
            df = geo_mapper.add_population_column(df, geocode_type="state_name", geocode_col=source_geo)
            df = geo_mapper.add_geocode(df, "state_name", "state_code", from_col="state_name")
            df = geo_mapper.add_geocode(df, "state_code", self.geo_res, from_col="state_code", new_col="geo_id")
            columns_to_keep = list(self.params["result_columns"].keys()) + ["population"]
            self.log.info(columns_to_keep)
            df = df[columns_to_keep]
            df_lst = []
            for signal_column in self.signal_columns:
                partial_df = geo_mapper.aggregate_by_weighted_sum(df, "geo_id", signal_column, time_col, "population")
                partial_df.rename(columns={f"weighted_{signal_column}": signal_column}, inplace=True)
                df_lst.append(partial_df)
            df = pd.concat(df_lst, ignore_index=True)
            self.log.info(f"geomapped columns: {df.columns}")

        # need to be weighted
        elif self.geo_res == "msa":
            source_geo = self.geo_columns[1]
            df = geo_mapper.add_population_column(df, geocode_type="fips", geocode_col=source_geo)
            df = geo_mapper.add_geocode(df, "fips", self.geo_res,  from_col="fips", new_col="geo_id")
            df_lst = []
            columns_to_keep = list(self.params["result_columns"].keys()) + ["population"]
            df = df[columns_to_keep]
            for signal_column in self.signal_columns:
                partial_df = geo_mapper.aggregate_by_weighted_sum(df, "geo_id", signal_column, time_col, "population")
                partial_df.rename(columns={f"weighted_{signal_column}": signal_column}, inplace=True)
                df_lst.append(partial_df)
            df = pd.concat(df_lst, ignore_index=True)
            self.log.info(f"geomapped columns: {df.columns}")
        elif self.geo_res == "county":
            df["geo_id"] = df["fips"]

        self.log.info('Geomapped dataframe', len(df),)
        self.log.info('Geomapped dataframe', df.head(4), )
        return df

    def insert_into_table(self, context, pg_hook, df):
        pg_hook.run(self.ddl_sql)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()
        columns_to_keep = list(self.params["result_columns"].keys())
        df = df[columns_to_keep]
        self.log.info('Inserting into table', len(df),)
        values = df.values.tolist()
        sql = f"INSERT INTO {self.params['result_table_name']}_{ context['ds_nodash'] } ({', '.join(columns_to_keep)}) VALUES %s"
        execute_values(cursor, sql, values)
        conn.commit()
        cursor.close()
        conn.close()

    def get_openlineage_facets_on_complete(self, ti: TaskInstance) -> OperatorLineage:
        pg_hook = PostgresHook(self.conn_id)
        namespace = pg_hook.get_uri()
        input_name = f"airflow.{self.source_table_name}_{ti.execution_date.strftime('%Y%m%d')}"
        output_name = f"airflow.{self.params['result_table_name']}_{ti.execution_date.strftime('%Y%m%d')}"

        database_info = pg_hook.get_openlineage_database_specific_lineage(ti)
        return OperatorLineage(
            inputs=[Dataset(namespace=namespace, name=input_name)] + database_info.inputs,
            outputs=[Dataset(namespace=namespace, name=output_name)] + database_info.outputs,
            run_facets=database_info.run_facets,
            job_facets=database_info.job_facets
        )

    # def get_openlineage_facets_on_failed(self, ti: TaskInstance) -> OperatorLineage:



