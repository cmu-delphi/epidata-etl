{#
    The current dashboard's CSVs use "N/A" (not just blank cells) for missing
    values -- e.g. territories don't report HPIV/ADV/HMPV/EVRV/HCoV subtype
    breakdowns at all some weeks. Chain a few observed/documented sentinel
    spellings (see docs/api/rvdss.md's "Missingness" section) through NULLIF
    before casting, so any of them become a real NULL instead of a cast error.
#}
{% macro safe_num(col) -%}
CAST(NULLIF(NULLIF(NULLIF(NULLIF(NULLIF(NULLIF(NULLIF({{ col }}, ''), 'N/A'), 'NA'), 'NC'), 'NR'), 'Not tested'), 'Not Available') AS DOUBLE PRECISION)
{%- endmacro %}
{# Live files have no HPIV total column; only backfill files do. #}
ALTER TABLE {{ params.source }}.{{ params.from_table_name }} ADD COLUMN IF NOT EXISTS {{ params.hpiv_total_raw }} TEXT;
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
WITH base AS (
    SELECT
        CAST(NULLIF(date, '') AS DATE) AS time_value,
        CASE
            WHEN LOWER(TRIM(ReportingLaboratory)) IN ({% for n in params.nation_names %}'{{ n }}'{{ ", " if not loop.last }}{% endfor %})
                THEN 'nation'
            WHEN LOWER(TRIM(ReportingLaboratory)) IN ({% for n in params.aggregate_region_names %}'{{ n }}'{{ ", " if not loop.last }}{% endfor %})
                THEN 'region'
            WHEN LOWER(TRIM(ReportingLaboratory)) IN ({% for n in params.province_name_to_abbr.keys() %}'{{ n }}'{{ ", " if not loop.last }}{% endfor %})
                THEN 'province'
            ELSE 'lab'
        END AS geo_type,
        CASE
            WHEN LOWER(TRIM(ReportingLaboratory)) IN ({% for n in params.nation_names %}'{{ n }}'{{ ", " if not loop.last }}{% endfor %})
                THEN 'ca'
            WHEN LOWER(TRIM(ReportingLaboratory)) IN ({% for n in params.aggregate_region_names %}'{{ n }}'{{ ", " if not loop.last }}{% endfor %})
                THEN LOWER(TRIM(ReportingLaboratory))
            {% for name, abbr in params.province_name_to_abbr.items() -%}
            WHEN LOWER(TRIM(ReportingLaboratory)) = '{{ name }}' THEN '{{ abbr }}'
            {% endfor -%}
            ELSE LOWER(TRIM(ReportingLaboratory))
        END AS geo_value,
        {% for raw, signal in params.raw_to_signal.items() -%}
        {{ safe_num(raw) }} AS {{ signal }},
        {% endfor -%}
        {{ safe_num(params.hpiv_total_raw) }} AS hpiv_total_reported
    FROM {{ params.source }}.{{ params.from_table_name }}
),
derived AS (
    SELECT
        time_value, geo_type, geo_value,
        {% for signal in params.raw_to_signal.values() -%}
        {{ signal }},
        {% endfor -%}
        {% for signal, source in params.derived_copy_signals.items() -%}
        {{ source }} AS {{ signal }},
        {% endfor -%}
        COALESCE(
            hpiv_total_reported,
            CASE WHEN {% for s in params.hpiv_subtype_signals %}{{ s }} IS NULL{{ " AND " if not loop.last }}{% endfor %} THEN NULL
                 ELSE {% for s in params.hpiv_subtype_signals %}COALESCE({{ s }}, 0){{ " + " if not loop.last }}{% endfor %}
            END
        ) AS hpiv_positive_tests
    FROM base
),
final AS (
    SELECT
        *,
        {% for pct_signal, pair in params.pct_positive_pairs.items() -%}
        CASE WHEN {{ pair[1] }} IS NULL OR {{ pair[1] }} = 0 THEN NULL ELSE {{ pair[0] }} / {{ pair[1] }} * 100 END AS {{ pct_signal }}{{ "," if not loop.last }}
        {% endfor %}
    FROM derived
)
SELECT time_value, geo_type, geo_value
     {% for signal in params.all_signals %}, {{ signal }}{% endfor %}
FROM final
UNION ALL
SELECT time_value, 'region' AS geo_type, geo_value
     {% for signal in params.all_signals %}, {{ signal }}{% endfor %}
FROM final
WHERE geo_type = 'province'
  AND geo_value IN ({% for abbr in params.dual_province_region_abbrs %}'{{ abbr }}'{{ ", " if not loop.last }}{% endfor %})
