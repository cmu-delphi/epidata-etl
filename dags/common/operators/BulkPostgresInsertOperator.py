import pandas as pd
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.postgres.hooks.postgres import PostgresHook


class BulkPostgresInsertOperator(BaseOperator):
    @apply_defaults
    def __init__(self, conn_id, table_name, data_path, *args, **kwargs):
        super(BulkPostgresInsertOperator, self).__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.table_name = table_name
        self.data_path = data_path
        self.chunk_size = 100000

    def execute(self, context):
        execution_date_str = context['ds_nodash']
        filename = execution_date_str + ".csv"
        data_full_path = f"{self.data_path}/{filename}"
        self.log.info(f"reading into {filename}")
        df = pd.read_csv(data_full_path)
        rows = df.values.tolist()
        pg_hook = PostgresHook(self.conn_id)
        for i in range(0,len(rows), self.chunk_size):
            rows_to_insert = rows[i:i+self.chunk_size]
            pg_hook.insert_rows(
                table=f"{self.table_name}_{execution_date_str}",
                rows=rows_to_insert,
                target_fields=list(df.columns),
                commit_every=self.chunk_size,
                executemany=True,
                fast_executemany=True
            )


