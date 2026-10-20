-- Sewersheds that the pop-weighted aggregates cannot place in a county:
--   no msa_state piece at all (no home state either), or
--   counties_served has names but none of them matched, so the site fell back
--   to a state-only piece in a jurisdiction that has counties.
-- A NULL counties_served, and jurisdictions with no counties in the crosswalk
-- (for example GU and VI), are expected and are not reported.
WITH site_piece AS (
    SELECT
        from_val AS site_id,
        BOOL_OR(to_val NOT LIKE '{{ params.state_only_piece_prefix }}%') AS has_county_piece,
        MAX(REPLACE(to_val, '{{ params.state_only_piece_prefix }}', '')) FILTER (
            WHERE to_val LIKE '{{ params.state_only_piece_prefix }}%'
        ) AS state_only_state
    FROM {{ params.pipeline_id }}.{{ params.pairs_table_name }}
    WHERE from_type = 'sewershed' AND to_type = '{{ params.msa_state_geo }}'
    GROUP BY from_val
)
SELECT DISTINCT aux.geo_value
FROM {{ params.pipeline_id }}.{{ params.aux_table_name }} aux
LEFT JOIN site_piece ON site_piece.site_id = aux.geo_value
WHERE site_piece.site_id IS NULL
    OR (
        NOT site_piece.has_county_piece
        AND aux.counties_served IS NOT NULL
        AND site_piece.state_only_state IN (
            SELECT geo_val FROM {{ params.crosswalk_table_name }}_geo_pop WHERE geo_type = 'state'
        )
    )
ORDER BY aux.geo_value;
