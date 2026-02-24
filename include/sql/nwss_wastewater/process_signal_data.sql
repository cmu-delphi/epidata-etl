DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }} CASCADE;
--need to drop type to avoid UniqueViolation: duplicate key value violates unique constraint
drop type if exists {{ params.source }}.{{ params.to_table_name }} CASCADE;

CREATE TABLE {{ params.source }}.{{ params.to_table_name }}
(   geo_id varchar(255),
    time_value date,
    val float,
    CONSTRAINT {{ params.to_table_name }}_idx
        UNIQUE (geo_id, time_value)

);

INSERT INTO {{ params.source }}.{{ params.to_table_name }} (geo_id, time_value, val)
(SELECT {{ params.geo_col }} as geo_id, {{ params.date_col }} as time_value, {{ params.signal }} as val from {{ params.source }}.{{ params.from_table_name }}
WHERE {{ params.filter_stmt }})
ON CONFLICT (geo_id, time_value) do nothing
;