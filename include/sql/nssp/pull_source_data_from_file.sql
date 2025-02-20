COPY {{ params.table_name }}_{{ ds_nodash }} ({{ params.columns }})
FROM '{{ params.data_path }}/{{ ds_nodash }}.csv'
WITH (FORMAT csv, HEADER true, NULL 'NULL')
;