from typing import List, Union, Dict, Any
from airflow.models import BaseOperator

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.decorators import apply_defaults




class PreProcessOperator(BaseOperator):
    @apply_defaults
    def __init__(self, conn_id: str, geo_res:str,
                 source_table_name: str,
                 result_table_name: str,
                 columns: List[str],
                 geo_columns: Union[str, List[str]],
                 *args, **kwargs):
        super(PreProcessOperator, self).__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.geo_res = geo_res
        self.geo_columns = geo_columns
        self.source_table_name = source_table_name
        self.result_table_name = result_table_name
        self.columns = columns

    def execute(self, context):
        pg_hook = PostgresHook(postgres_conn_id=self.conn_id)
        sql = self.build_query(context)
        pg_hook.run(sql)
    def build_query(self, context):
        base_sql = f"""
        create table if not exists { self.result_table_name }_{ context['ds_nodash'] }
            ({ ", ".join(self.columns) }) as
            select { ", ".join(self.columns) }
            from { self.source_table_name }_{ context['ds_nodash'] }
        """
        filter_query = ""
        if self.geo_res == "nation":
            filter_query = "where geography = 'United States';"

        elif self.geo_res == "state":
            filter_query = f"""
            where  {self.geo_columns[0]} != 'United States' and
                  {self.geo_columns[1]} = 'All'
                   ;
            """
        elif self.geo_res == "hhs":
            filter_query = f"""
            where  {self.geo_columns[0]} != 'United States' and
                  {self.geo_columns[1]} = 'All'
                   ;
            """
        elif self.geo_res == "county":
            filter_query = f""" where  {self.geo_columns[1]} != 'All';"""

        sql = base_sql + filter_query
        return sql










