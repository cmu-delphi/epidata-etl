-- This could be sped up by using triggers instead to only insert the relevant new rows on update
-- time value table
CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_time_value AS
SELECT DISTINCT signal, time_value FROM {{ params.dag_schema }}_versioned.{{ params.sub_source }}
ORDER BY signal DESC, time_value ASC
WITH NO DATA;
REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_time_value;
CREATE INDEX IF NOT EXISTS signal_time_value ON {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_time_value (signal, time_value);
CREATE INDEX IF NOT EXISTS time_value ON {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_time_value (time_value);
CREATE INDEX IF NOT EXISTS signal ON {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_time_value (signal);

-- version table
CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_all_versions AS
SELECT DISTINCT report_ts_nominal_start, signal FROM {{ params.dag_schema }}_versioned.{{ params.sub_source }}
ORDER BY report_ts_nominal_start ASC, signal ASC
WITH NO DATA;
REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_all_versions;

-- other keys
CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_other_keys AS
SELECT DISTINCT
{% for key_name in params.metadata_keys -%}
   {{key_name}}{{ ", " if not loop.last else "" }}
{% endfor -%}
FROM {{ params.dag_schema }}_versioned.{{ params.sub_source }}
ORDER BY 
{% for key_name in params.metadata_keys -%}
   {{key_name}} ASC{{ ", " if not loop.last else "" }}
{% endfor -%}
WITH NO DATA;
REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_other_keys;

CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_coverage_crossref AS
SELECT
'{{ params.dag_schema }}' as source,
signal,
geo_type,
geo_value,
MIN(time_value) AS min_time_value,
MAX(time_value) AS max_time_value
FROM {{ params.dag_schema }}_versioned.{{ params.sub_source }}
GROUP BY signal, geo_type, geo_value
WITH NO DATA;
REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.metadata_{{ params.sub_source }}_coverage_crossref;
