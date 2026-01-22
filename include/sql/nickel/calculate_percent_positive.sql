DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
-- Use numerator and denominator to calculate percent
-- positiviity, sample size, and standard error.
SELECT
    signal,
    geo_type,
    geo_value,
    fill_method,
    time_value,
    -- To mask market share information, we will report standard error instead of sample size.
    -- We will also adjust values as follows:
	--		Draw a number S1 uniformly at random from [0.98, 1.02]
	--		Instead of raw percent positive, publish percentage*S1
	--		Similarly, draw a different number S2 uniformly at random from [0.98, 1.02]
	--		Instead of the raw stderr, publish stderr*S2
	-- RANDOM drawns numbers from 0-1, so scale range and re-center around 1.0.
	((4 * RANDOM() - 2) + 100) / 100 as perc_rand_factor,
	((4 * RANDOM() - 2) + 100) / 100 as stderr_rand_factor,
    -- Use this approach to calculate percent positive and standard errors:
    -- https://cmu-delphi.github.io/delphi-epidata/api/covidcast-signals/fb-survey.html#adjusting-other-percentage-estimators
    -- To prevent observations and standard errors from being zero, we add a pseudo-observation of 1/2 with weight 1/n.
    -- This psuedo-observation can be thought of as equivalent to using a Bayesian estimate of the proportion, with a Jeffreys prior.
    {% for value_col in params.value_cols -%}
        {% if value_col not = '{{ reference_col }}' -%}
            ({{ value_col }} + 0.5) / ({{ reference_col }} + 1) * 100.0 * perc_rand_factor as {{ value_col }}_perc_pos,
            SQRT({{ value_col }}_perc_pos * (1 - {{ value_col }}_perc_pos) / ({{ reference_col }} + 1)) * 100.0 * stderr_rand_factor as {{ value_col }}_perc_pos_stderr
            {{"" if loop.last else ", " }}
        {% endif -%}
    {% endfor -%}
FROM {{ params.source }}.{{ params.from_table_name }}
;