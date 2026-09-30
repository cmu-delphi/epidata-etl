-- Build a temporary table of the previous versioned row for each key in the source.
--
-- Dispatches at render time on is_latest (computed by ingest-setup.sql):
--   is_latest = 1 (fast path): INNER JOIN on open rows (report_ts_nominal_end IS NULL).
--     Hash-joins the source against a scan of the _open_versions partial index (open rows only).
--   is_latest = 0 (slow patch path): LATERAL seek for the most recent row at or
--     before the current timestamp. Uses the _prev_version_lookup index for
--     O(log N) per key.
--
-- These two paths are semantically equivalent for in-order ingests: for the
-- latest insert the open row is always the correct predecessor. They diverge
-- for patches, where the open row may be a later interval and the LATERAL seek
-- is needed to find the correct predecessor at or before the current timestamp.
--
-- ctid is used to do efficient updates to the main table: that way UPDATE
-- doesn't have to do an index scan, and can go directly to the row to
-- update.
--
-- Optional time_window_column/time_window_days filters narrow the scan to
-- recent data only. When time_window_days < 0, filters are omitted.

-- Force a hash join for the source × versioned key-join below. Reset at the
-- bottom of the file so this doesn't leak into the rest of the pipeline
-- (versioning runs all steps in one transaction, so a bare SET would persist).
SET enable_mergejoin = off;
{% if params.is_latest == 1 %}
-- Also disable nested loops on the fast path: pg_stats null_frac for
-- report_ts_nominal_end can be sampled as 0 on huge tables (open rows are
-- ~0.1% of a multi-billion-row table), making the planner think the partial
-- index holds ~1 row and drive a nested loop from a full scan of it. The hash
-- join (partial-index scan hashed, source seq-scanned) is correct regardless
-- of that estimate. The is_latest = 0 LATERAL path still needs nested loops.
SET enable_nestloop = off;
{% endif %}

-- Fresh statistics for the staging table, which was just written by the
-- upstream pipeline steps.
ANALYZE {{ params.dag_schema }}.{{ params.source_table_name }};

CREATE TEMPORARY TABLE previous_version ON COMMIT DROP AS (
{% if params.is_latest == 1 %}
    SELECT main.*, main.ctid AS row_ctid
    FROM {{ params.dag_schema }}.{{ params.source_table_name }} AS keys
    INNER JOIN {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
    ON
        {% for key in params.primary_keys -%}
            main.{{ key }} = keys.{{ key }} AND
        {% endfor -%}
        main.report_ts_nominal_end IS NULL
    {% if params.time_window_days >= 0 -%}
    WHERE
        keys.{{ params.time_window_column }} >= '{{ params.report_ts_nominal }}'::date - INTERVAL '{{ params.time_window_days }} days'
    {% endif -%}
{% else %}
    SELECT pv.*
    FROM {{ params.dag_schema }}.{{ params.source_table_name }} AS keys
    LEFT JOIN LATERAL (
        SELECT main.*, main.ctid AS row_ctid
        FROM {{ params.dag_schema }}_versioned.{{ params.version_table_name }} AS main
        WHERE
            {% for key in params.primary_keys -%}
                main.{{ key }} = keys.{{ key }} AND
            {% endfor -%}
            main.report_ts_nominal_start <= '{{ params.report_ts_nominal }}'::timestamp
            {% if params.time_window_days >= 0 -%}
            AND main.{{ params.time_window_column }} >= '{{ params.report_ts_nominal }}'::date - INTERVAL '{{ params.time_window_days }} days'
            {% endif -%}
        ORDER BY main.report_ts_nominal_start DESC
        LIMIT 1
    ) pv ON TRUE
    WHERE pv.report_ts_nominal_start IS NOT NULL
{% endif %}
);

RESET enable_mergejoin;
{% if params.is_latest == 1 %}
RESET enable_nestloop;
{% endif %}