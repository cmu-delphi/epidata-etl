import os
from pathlib import Path

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.postgres.hooks.postgres import PostgresHook

from common.hooks.socrata_hook import SocrataHook

class SocrataOperator(BaseOperator):

    @apply_defaults
    def __init__(self, conn_id, table_name, socrata_token, dataset_id, data_path, *args, **kwargs):
        super(SocrataOperator, self).__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.table_name = table_name
        self.socrata_token = socrata_token
        self.dataset_id = dataset_id
        self.data_path = data_path

    def execute(self, context):
        hook = SocrataHook(socrata_token=self.socrata_token)
        df = hook.get_data(dataset_id=self.dataset_id)

        # Ensure the directory exists
        os.makedirs(os.path.dirname(self.data_path), exist_ok=True)
        execution_date_str = context['ds_nodash']
        source_name = self.table_name.split(".")[1]
        filename = f"{source_name}_{execution_date_str}.csv"
        data_full_path = f"{self.data_path}/{filename}"
        self.log.info(f"writing into {filename}")
        df.to_csv(data_full_path, index=False, na_rep='NULL')
        columns = ", ".join([f"{col}" for col in df.columns])
        self.log.info(f"pushing columns: {columns} to xcom")
        pg_hook = PostgresHook(self.conn_id)
        pg_hook.run(f'''
            COPY {self.table_name}_{execution_date_str} ({columns})
            FROM '{data_full_path}'
            WITH (FORMAT csv, HEADER true, NULL 'NULL')

            ;
         ''')
