-- sample_id is a random UUID. Using it directly as a key causes B-tree page splits
-- on every insert, since new values land at random index positions rather than
-- appending to the end. We map each UUID to a bigserial surrogate (sample_index) so
-- downstream tables index on a monotonically increasing integer instead.
CREATE TABLE IF NOT EXISTS {{ params.source }}.samples (
    id        bigserial PRIMARY KEY,
    sample_id text NOT NULL UNIQUE
);

INSERT INTO {{ params.source }}.samples (sample_id)
SELECT DISTINCT sample_id
FROM {{ params.source }}.{{ params.from_table_name }}
WHERE sample_id IS NOT NULL
ON CONFLICT (sample_id) DO NOTHING;

-- There are a couple early files with different schemas. Rename them.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = '{{ params.source }}'
          AND table_name = '{{ params.from_table_name }}'
          AND column_name = 'sewershed_id'
    ) THEN
        ALTER TABLE {{ params.source }}.{{ params.from_table_name }}
        RENAME COLUMN sewershed_id TO site;
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = '{{ params.source }}'
          AND table_name = '{{ params.from_table_name }}'
          AND column_name = 'wwtp_jurisdiction'
    ) THEN
        ALTER TABLE {{ params.source }}.{{ params.from_table_name }}
        RENAME COLUMN wwtp_jurisdiction TO state_territory;
    END IF;
END $$;


DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    {% for key in params.columns.keys() if key != 'sample_id' -%}
        {% if key in params.signal_columns -%}
            CAST({{ key }} AS DOUBLE PRECISION),
        {% elif params.columns[key].upper() == 'INT' -%}
            CASE WHEN pg_input_is_valid({{ key }}, 'NUMERIC') THEN SPLIT_PART({{ key }}, '.', 1)::INT ELSE NULL END AS {{ key }},
        {% elif params.columns[key].upper() == 'BOOLEAN' -%}
            CASE WHEN pg_input_is_valid({{ key }}, 'BOOLEAN') THEN {{ key }}::BOOLEAN ELSE NULL END AS {{ key }},
        {% elif params.columns[key].upper() != 'TEXT' -%}
            CAST({{ key }} AS {{ params.columns[key] }}) AS {{ key }},
        {% else -%}
            {{ key }},
        {% endif -%}
    {% endfor -%}
    s.id AS sample_index
FROM {{ params.source }}.{{ params.from_table_name }} raw
JOIN {{ params.source }}.samples s ON s.sample_id = raw.sample_id;

-- TODO: add a step that makes sure that flowpop is actually just the concentration over the flow value
-- TODO: same for the microbial normalized version
