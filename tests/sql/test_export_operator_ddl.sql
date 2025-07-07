create table if not exists {{ params.source_table_name }}_{{ ds_nodash }}(
    timestamp date,
    geo_id text,
    signal float
);
