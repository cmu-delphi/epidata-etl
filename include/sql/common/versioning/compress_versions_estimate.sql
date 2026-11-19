-- Estimate, per signal and from a sample, how many rows compress_versions.sql
-- keeps, and how many of the kept rows get a new end.
-- Run by `etl compress-versions estimate` and `survey`. Read-only.
--
-- A TABLESAMPLE picks rows. For each sampled row, the full version chain of its
-- key is read through the primary key index and compressed by the
-- compress_versions.sql rule. A sampled row stands for its key's chain in
-- proportion to the chain's length, so sum(kept / chain_rows) over the sampled
-- rows, scaled by (table rows / sampled rows), estimates the rows kept. The same
-- holds for updated. At 100 percent both are exact.
--
-- Returns one row per signal (NULL when the table has no signal column):
-- signal, sampled_rows, kept_ratio_sum, updated_ratio_sum.
--
-- Jinja parameters:
--   table, key_columns, value_columns, has_signal (see compress_versions.sql)
--   sample_percent, seed

{% import 'compress_versions_macros.sql' as macros -%}
{% set signal = 'sampled.signal' if params.has_signal else 'NULL::text' -%}

SET LOCAL statement_timeout = 0;

WITH sampled AS MATERIALIZED (
    SELECT {{ params.key_columns | join(', ') }}
    FROM {{ params.table }} TABLESAMPLE SYSTEM ({{ params.sample_percent }}) REPEATABLE ({{ params.seed }})
)
SELECT
    {{ signal }} AS signal,
    count(*) AS sampled_rows,
    sum(chain.kept::numeric / chain.chain_rows) AS kept_ratio_sum,
    sum(chain.updated::numeric / chain.chain_rows) AS updated_ratio_sum
FROM sampled
CROSS JOIN LATERAL (
    SELECT
        max(chain_rows) AS chain_rows,
        count(*) AS kept,
        count(*) FILTER (WHERE new_end IS DISTINCT FROM report_ts_nominal_end) AS updated
    FROM (
        SELECT
            report_ts_nominal_end,
            chain_rows,
            lead(report_ts_nominal_start) OVER (ORDER BY report_ts_nominal_start) AS new_end
        FROM (
            SELECT
                report_ts_nominal_start,
                report_ts_nominal_end,
                count(*) OVER () AS chain_rows,
                is_first OR NOT ({{ macros.same_values(params.value_columns, '', 'prev_') }}) AS keep
            FROM (
                SELECT
                    report_ts_nominal_start,
                    report_ts_nominal_end,
                    {% for column in params.value_columns -%}
                    {{ column }},
                    lag({{ column }}) OVER key_versions AS prev_{{ column }},
                    {% endfor -%}
                    row_number() OVER key_versions = 1 AS is_first
                FROM {{ params.table }} AS versions
                WHERE {% for key in params.key_columns -%}
                    versions.{{ key }} = sampled.{{ key }} AND
                {% endfor -%}
                    TRUE
                WINDOW key_versions AS (ORDER BY report_ts_nominal_start)
            ) AS with_previous
        ) AS flagged
        WHERE keep
    ) AS kept_rows
) AS chain
GROUP BY {{ signal }}
ORDER BY {{ signal }};
