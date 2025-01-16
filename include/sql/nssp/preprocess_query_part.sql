create table {{ params.result_table_name }}_{{ ds_nodash }}
({{ params.columns }}) as
select {{ params.columns }}
from {{ params.source_table_name }}
{{ params.filter_query }}