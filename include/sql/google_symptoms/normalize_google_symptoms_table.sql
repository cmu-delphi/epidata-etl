-- Group symptom sets together into signals.
INSERT INTO {{ params.source }}.{{ params.result_table_name }}_{{ ds_nodash }} (
    {% for col in params.base_column_mapping.values() -%}
        {{ col }},
    {% endfor -%}
    {% for signal in params.signal_mapping.keys() -%}
        {{ signal }}{{ ", " if not loop.last else "" }}
    {% endfor -%}
) SELECT
    {% for src_col, dest_col in params.base_column_mapping.items() -%}
        {{ src_col }} as {{ dest_col }},
    {% endfor -%}
    {% for signal, symptoms in params.signal_mapping.items() -%}
        -- Compute each signal set as the arithmetic mean of all component
        -- symptoms. If a component symptom is missing, NaN, or NULL, fill it
        -- with 0. If _all_ component symptoms are missing, report the signal
        -- set as NULL.
        CASE
            WHEN
                -- Check if _all_ component symptoms are reported as 'NaN'/NULL by the source. Convert
                -- all NaNs to NULLs so `IS NULL` captures them.
                {% for symptom in symptoms -%}
                    NULLIF( {{ symptom }} , 'NaN') IS NULL {{ " AND " if not loop.last else "" }}
                {% endfor -%}
            THEN
                NULL
            ELSE
                (
                    -- Some values are reported as 'NaN' by the source. Convert
                    -- all NaNs to NULLs so 'COALESCE' properly replaces them with
                    -- 0.
                    {% for symptom in symptoms -%}
                        COALESCE(NULLIF( {{ symptom }} , 'NaN'), 0) {{ " + " if not loop.last else "" }}
                    {% endfor -%}
                ) / {{ symptoms|length }}
        END as {{ signal }}
        {{ ", " if not loop.last else "" }}
    {% endfor -%}
FROM {{ params.source }}.{{ params.source_table_name }}_{{ ds_nodash }} as t;

-- Handle state codes which are prefixed with "US-", e.g. "US-AK".
UPDATE {{ params.source }}.{{ params.result_table_name }}_{{ ds_nodash }}
SET geo_value = LOWER(SUBSTRING(geo_value, 4))
WHERE LENGTH(geo_value) = 5;

-- Handle FIPS codes which are prefixed with "US-XX-", e.g. "US-AK-02020".
UPDATE {{ params.source }}.{{ params.result_table_name }}_{{ ds_nodash }}
SET geo_value = LPAD(SUBSTRING(geo_value, 7), 5, '0')
WHERE LENGTH(geo_value) = 11;
