-- Normalize the raw sleepcycle table into a long *count* table.
--
-- The pipeline runs in count space (see constants.py / docs/README.md
-- "Count-space pipeline"): every output row is an additive count, so
-- geo-aggregation and smoothing are exact linear sums, though they do not
-- commute once min_required censoring applies -- geomap runs before
-- smoothing. The source is already typed and
-- clean (county-grain CSV with a Date column and Float64 measures), so the work
-- here is the pivot plus backing out the numerator count. We emit, per
-- (time_value, geo_value):
--   * one row per numerator measure, value = the backed-out numerator COUNT
--     (proportion * user_count; percentage measures are scaled /100 first), and
--   * one denominator row (measure = params.denominator_measure, value =
--     user_count), which rides through the DP step unnoised and is the divisor
--     in the final post-process.
-- `geo_value` is the 5-digit county FIPS, zero-padded so "06001" and "6001"
-- never collide in the DP canonical key.
--
-- This is also where the snapshot's time window is applied. The asset step
-- archives the full source table, so the filter lives here, ahead of the pivot
-- that triples the row count. It is anchored on the snapshot's own report date,
-- NOT wall-clock, so replaying an old S3 file reproduces the same rows.
-- time_window_days < 0 processes the snapshot's whole history.

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    {{ params.date_column }}::date              AS time_value,
    LPAD({{ params.geo_column }}::text, 5, '0') AS geo_value,
    v.measure,
    v.value
FROM {{ params.source }}.{{ params.from_table_name }}
CROSS JOIN LATERAL (VALUES
    -- Numerator counts: proportion (pct/100 for percentage measures) * user_count.
    -- DP SENSITIVITY CAVEAT: backing out the count this way assumes the source pct
    -- is full float precision, so k recovers the TRUE integer count and Δ=1 holds.
    -- If the provider ever ROUNDS the pct (e.g. to 2 decimals), the recovered stat
    -- moves on a grid of n*unit/100 and one person can jump it by that step, so
    -- effective sensitivity exceeds 1 and the stated epsilon no longer holds.
    -- Cheap sanity check: backed-out counts should land ~on integers; if they start
    -- landing on a coarser grid, the source began rounding -- revisit DP params.
    {% for measure in params.measures -%}
    ('{{ measure }}', ({{ measure }}::double precision{% if measure in params.percentage_measures %} / 100.0{% endif %}) * {{ params.sample_size_column }}::double precision),
    {% endfor -%}
    -- Denominator measure: the sample size itself, carried as its own count row.
    ('{{ params.denominator_measure }}', {{ params.sample_size_column }}::double precision)
) AS v(measure, value)
-- Drop rows with no sample backing them; they cannot be safely noised.
WHERE {{ params.sample_size_column }} IS NOT NULL
  AND {{ params.sample_size_column }}::int > 0
{%- if params.time_window_days >= 0 %}
  AND {{ params.date_column }}::date >= '{{ params.report_ts_nominal }}'::date - INTERVAL '{{ params.time_window_days }} days'
{%- endif %}
;

-- Indexes for the county->geo geomap join on FIPS and per-measure scans.
CREATE INDEX ON {{ params.source }}.{{ params.to_table_name }} (geo_value);
CREATE INDEX ON {{ params.source }}.{{ params.to_table_name }} (measure, time_value);
ANALYZE {{ params.source }}.{{ params.to_table_name }};
