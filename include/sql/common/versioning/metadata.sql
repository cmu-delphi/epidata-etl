-- This could be sped up by using triggers instead to only insert the relevant new rows on update

-- time value table
CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_time_value AS
SELECT DISTINCT
    {% if "signal" in params.primary_keys %}signal, {% endif -%}
    time_value
FROM {{ params.dag_schema }}_versioned.{{ params.version_table_name }}
ORDER BY {% if "signal" in params.primary_keys %}signal DESC, {% endif %}time_value ASC
WITH NO DATA;
REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_time_value;
CREATE INDEX IF NOT EXISTS {{ params.version_table_name }}_time_value_idx
    ON {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_time_value ({% if "signal" in params.primary_keys %}signal, {% endif %}time_value);
{% if "signal" in params.primary_keys %}
CREATE INDEX IF NOT EXISTS {{ params.version_table_name }}_signal_idx
    ON {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_time_value (signal);
{% endif %}

-- version table
CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_all_versions AS
SELECT DISTINCT
    report_ts_nominal_start
    {% if "signal" in params.primary_keys %}, signal{% endif %}
FROM {{ params.dag_schema }}_versioned.{{ params.version_table_name }}
ORDER BY report_ts_nominal_start ASC{% if "signal" in params.primary_keys %}, signal ASC{% endif %}
WITH NO DATA;
REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_all_versions;

-- other keys
CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_other_keys AS
SELECT DISTINCT
{% for key_name in params.metadata_keys -%}
    {{ key_name }}{{ "" if loop.last else ", " }}
{% endfor %}
FROM {{ params.dag_schema }}_versioned.{{ params.version_table_name }}
ORDER BY
{% for key_name in params.metadata_keys -%}
    {{ key_name }} ASC{{ "" if loop.last else ", " }}
{% endfor %}
WITH NO DATA;
REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_other_keys;

-- coverage crossref: group by all primary keys except time_value and sample_index
{% set groupby_keys = params.primary_keys | reject("equalto", "time_value") | reject("equalto", "sample_index") | list %}
CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_coverage_crossref AS
SELECT
    '{{ params.dag_schema }}' AS source,
    {% for key in groupby_keys -%}
        {{ key }},
    {% endfor -%}
    MIN(time_value) AS min_time_value,
    MAX(time_value) AS max_time_value
FROM {{ params.dag_schema }}_versioned.{{ params.version_table_name }}
GROUP BY
{% for key in groupby_keys -%}
    {{ key }}{{ "" if loop.last else ", " }}
{% endfor %}
WITH NO DATA;
REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.metadata_{{ params.version_table_name }}_coverage_crossref;
