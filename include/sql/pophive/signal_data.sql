drop table if exists {{ params.result_table_name }}_{{ ds_nodash }};
create table {{ params.result_table_name }}_{{ ds_nodash }} as
select week_end as timestamp, geography, county, fips, {{ params.cols }} as val
from {{ params.source_table }}_{{ ds_nodash }};