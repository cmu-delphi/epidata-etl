-- Build a temporary table of the previous versioned row for each key in the source.
--
-- Dispatches at render time on is_latest:
--   is_latest = 1 (latest data): selects open rows (report_ts_nominal_end IS NULL).
--   is_latest = 0 (patch insert): DISTINCT ON to find the most recent row at or
--     before the current report_ts_nominal.

CREATE TEMPORARY TABLE previous_version ON COMMIT DROP AS (
{% if params.is_latest == 1 %}
    SELECT *
    FROM {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
    WHERE
        main.report_ts_nominal_end IS NULL
        AND main.report_ts_nominal_start <= '{{ params.report_ts_nominal }}'::timestamp
{% else %}
    SELECT DISTINCT ON (
        {% for key in params.primary_keys -%}
            main.{{ key }} {{ "" if loop.last else ", " }}
        {% endfor -%}
    )
    *
    FROM {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
    WHERE main.report_ts_nominal_start <= '{{ params.report_ts_nominal }}'::timestamp
    ORDER BY
        {% for key in params.primary_keys -%}
            main.{{ key }},
        {% endfor -%}
        main.report_ts_nominal_start DESC
{% endif %}
);
