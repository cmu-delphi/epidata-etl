-- =============================================================================
-- normalize_wastewater_table.sql
--
-- Converts a raw NWSS ingestion table (all text columns) into a typed,
-- normalized table ready for downstream processing.
--
-- Steps:
--   1. Build/extend the samples lookup table (UUID → bigserial surrogate key)
--   2. Patch legacy column names from early schema versions
--   3. Validate source values (fail on unrecognised sources)
--   4. Create the normalized table with typed columns, replacing sample_id with
--      the integer surrogate sample_index
--
-- Parameters (Jinja / Airflow):
--   params.source          -- schema name (e.g. nwss_wastewater)
--   params.from_table_name -- raw staging table to read from
--   params.to_table_name   -- typed output table to create
--   params.columns         -- dict of column_name → target SQL type
--   params.signal_columns  -- set of column names to cast as DOUBLE PRECISION
-- =============================================================================


-- -----------------------------------------------------------------------------
-- Step 1: samples surrogate-key table
--
-- Raw NWSS data identifies each measurement with a sample_id UUID. UUIDs are
-- random, so inserting them directly into a B-tree index causes page splits on
-- every insert (new values land at random positions rather than appending).
-- We maintain a stable mapping from each UUID to a bigserial integer
-- (sample_index) so that downstream tables can index on a monotonically
-- increasing key instead.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS {{ params.source }}.samples (
    id        bigserial PRIMARY KEY,
    sample_id text NOT NULL UNIQUE
);

INSERT INTO {{ params.source }}.samples (sample_id)
SELECT DISTINCT sample_id
FROM {{ params.source }}.{{ params.from_table_name }}
WHERE sample_id IS NOT NULL
ON CONFLICT (sample_id) DO NOTHING;


-- -----------------------------------------------------------------------------
-- Step 2: legacy column renames
--
-- A handful of early NWSS files were delivered with different column names
-- before CDC standardised the schema. Rename them in-place so the rest of
-- this script can assume a single consistent set of names.
--   sewershed_id    → site
--   wwtp_jurisdiction → state_territory
-- -----------------------------------------------------------------------------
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


-- -----------------------------------------------------------------------------
-- Step 3: validate source values
--
-- Fail loudly if any unrecognised source values appear so they get mapped
-- explicitly rather than passing through with inconsistent casing.
-- Add new values to both the CASE block below and this check.
-- -----------------------------------------------------------------------------
DO $$
DECLARE
    unknown_sources text;
BEGIN
    SELECT string_agg(DISTINCT source, ', ' ORDER BY source)
    INTO unknown_sources
    FROM {{ params.source }}.{{ params.from_table_name }}
    WHERE source NOT IN (
        'CDC_Biobot', 'CDC_Verily', 'State_Territory', 'WastewaterSCAN',
        'cdc_biobot', 'cdc_verily', 'state_territory', 'wws'
    );
    IF unknown_sources IS NOT NULL THEN
        RAISE EXCEPTION
            'Unknown nwss source values: [%]. Add mappings to normalize_wastewater_table.sql.',
            unknown_sources;
    END IF;
END $$;


-- -----------------------------------------------------------------------------
-- Step 4: typed output table
--
-- Iterates over params.columns and applies the appropriate cast for each type:
--
-- signal_columns  → DOUBLE PRECISION (measurement values; NULLs preserved)
-- INT columns → integer, with two layers of defence against bad data:
--    - SPLIT_PART(..., '.', 1) strips decimal points
--    - pg_input_is_valid guards against non-numeric strings (e.g. 'y', 'yes',
--        'change of primers') that labs occasionally enter in numeric fields by
--        mistake.  We attempt to recover the correct value by looking at all
--        other valid rows for the same site: if they all agree on a single
--        value we use it; if they disagree the value is genuinely ambiguous and
--        we fall back to NULL.
--BOOLEAN columns → pg_input_is_valid guards against non-boolean strings;
--                  invalid values become NULL.
-- other non-TEXT  → direct CAST to their type (this is floats)
-- TEXT            → passed through unchanged
--
-- the NULLs get flagged later for human review (the pipeline fails, but the
-- tables are still created)
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    {% for key in params.columns.keys() if key != 'sample_id' -%}
        {% if key in params.signal_columns -%}
            CAST({{ key }} AS DOUBLE PRECISION),  -- measurement value; keep as float
        {% elif params.columns[key].upper() == 'INT' -%}
            CASE
                -- SPLIT_PART strips trailing ".0" that Excel adds when serialising integers
                WHEN pg_input_is_valid({{ key }}, 'NUMERIC') THEN SPLIT_PART({{ key }}, '.', 1)::INT
                -- Non-numeric strings (e.g. 'change of primers') are lab entry errors.
                -- Recover from other rows at the same site: use the value only if all valid
                -- rows agree; NULL if they differ (ambiguous) or none exist.
                ELSE (
                    SELECT CASE WHEN MIN(val) = MAX(val) THEN MIN(val) ELSE NULL END
                    FROM (
                        SELECT SPLIT_PART(t.{{ key }}, '.', 1)::INT AS val
                        FROM {{ params.source }}.{{ params.from_table_name }} t
                        WHERE t.site = raw.site
                          AND pg_input_is_valid(t.{{ key }}, 'NUMERIC')
                    ) valid_vals
                )
            END AS {{ key }},
        {% elif params.columns[key].upper() == 'BOOLEAN' -%}
            -- pg_input_is_valid NULLs non-standard values
            -- If new unrecognised values appear, add explicit WHEN clauses here
            -- rather than silently losing the data.
            CASE
                WHEN LOWER(TRIM({{ key }})) IN ('not tested') THEN NULL
                WHEN pg_input_is_valid({{ key }}, 'BOOLEAN') THEN {{ key }}::BOOLEAN
                ELSE NULL
            END AS {{ key }},
        {% elif params.columns[key].upper() != 'TEXT' -%}
            CAST({{ key }} AS {{ params.columns[key] }}) AS {{ key }},
        {% elif key == 'source' -%}
            CASE {{ key }}
                WHEN 'cdc_biobot' THEN 'CDC_Biobot'
                WHEN 'cdc_verily' THEN 'CDC_Verily'
                WHEN 'state_territory' THEN 'State_Territory'
                WHEN 'wws' THEN 'WastewaterSCAN'
                ELSE {{ key }}
            END AS {{ key }},
        {% else -%}
            {{ key }},
        {% endif -%}
    {% endfor -%}
    s.id AS sample_index
FROM {{ params.source }}.{{ params.from_table_name }} raw
JOIN {{ params.source }}.samples s ON s.sample_id = raw.sample_id;

-- TODO: add a step that makes sure that flowpop is actually just the concentration over the flow value
-- TODO: same for the microbial normalized version
