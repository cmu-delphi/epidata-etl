"""operator to minick delphi_utils export_to_csv"""

from airflow.models import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.decorators import apply_defaults
from epiweeks import Week
from jinja2 import Template


class ExportOperator(BaseOperator):
    @apply_defaults
    def __init__(
        self,
        conn_id,
        sql,
        partial_file_name,
        export_path,
        signal_col,
        source_table_name,
        date_type="daily",
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.sql = sql
        self.partial_file_name = partial_file_name
        self.source_table_name = source_table_name
        self.signal_col = signal_col
        self.export_path = export_path
        self.date_type = date_type

    def execute(self, context):
        pg_hook = PostgresHook(postgres_conn_id=self.conn_id)
        source_table_name_full = f"{self.source_table_name}_{context['ds_nodash']}"
        result = pg_hook.get_records(f"select distinct timestamp from {source_table_name_full}")
        dates = [res[0] for res in result]
        params = {"source_table_name_full": source_table_name_full, "signal_col": self.signal_col}
        for ref_date in dates:
            self.log.info(f"Exporting {ref_date}")

            if self.date_type == "week":
                ref_date_epiweek = Week.fromdate(ref_date)
                params["export_dir"] = f"{self.export_path}/weekly_{ref_date_epiweek}_{self.partial_file_name}.csv"
            else:
                ref_date = ref_date.strftime("%Y-%m-%d")
                params["export_dir"] = f"{self.export_path}/{ref_date.replace('-', '')}_{self.partial_file_name}.csv"
            params["reference_date"] = ref_date

            with open(self.sql) as f:
                sql_str = f.read()
                template = Template(sql_str)
                rendered_sql = template.render({"params": params})
                pg_hook.run(rendered_sql)
