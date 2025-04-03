COPY (
SELECT geo_id, {{ params.signal_col }} as val FROM {{ params.source_table_name_full }}
where timestamp = '{{ params.reference_date }}'
) TO '{{ params.export_dir }}' WITH CSV HEADER;
