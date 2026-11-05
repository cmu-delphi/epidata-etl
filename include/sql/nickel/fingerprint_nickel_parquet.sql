-- DuckDB dialect. The attribution fingerprint of one raw drop: encounters per
-- (zip, encountertype) over fixed, fully mature reference windows. Every drop
-- carries all of history, so the same windows can be read from each drop and
-- compared zip by zip. See dags/delphi_nickel/docs/README.md § Drop fingerprint.
SELECT
    '{{ params.source_date }}'::DATE AS source_date,
    '{{ params.raw_file_name }}' AS raw_file_name,
    windows.window_start,
    windows.window_end,
    -- Same padding as normalize (README § Data quality); '' keeps rows with no zip comparable.
    COALESCE(CASE WHEN length(zip) IN (3, 4) THEN lpad(zip, 5, '0') ELSE zip END, '') AS zip,
    encountertype,
    COALESCE(SUM({{ params.reference_col }}), 0)::DOUBLE AS encounters,
    -- The task flips this once the drop passes the check or is accepted.
    FALSE AS accepted
FROM parquet_source
JOIN (
    VALUES
    {% for window_start, window_end in params.windows -%}
    ('{{ window_start }}'::DATE, '{{ window_end }}'::DATE){{ "," if not loop.last }}
    {% endfor -%}
) AS windows(window_start, window_end)
    ON parquet_source.reference_date BETWEEN windows.window_start AND windows.window_end
WHERE parquet_source.encountertype IN {{ params.encountertypes_to_keep }}
GROUP BY ALL
