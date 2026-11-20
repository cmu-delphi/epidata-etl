-- =============================================================================
-- drop ci_lower and ci_upper from nickel_versioned.main and main_audit
--
-- The nickel Wilson interval let anyone solve back the exact denominator and
-- the count of reporting counties, and the nickel denominator is not public.
-- The pipeline stops writing these columns in the same change. See
-- dags/delphi_nickel/docs/README.md § No confidence intervals.
--
-- Dropping the columns removes every stored interval, old versions included.
-- `value` does not change, so no backfill is needed.
--
-- The audit trigger functions name each column. versioning_setup_task creates
-- the triggers only when after_insert_nickel_main is missing, so this drops
-- both triggers and their functions. The next nickel run creates them again
-- from the new column list.
--
-- Apply after cast-api stops selecting ci_lower and ci_upper for nickel.
-- Pause the nickel DAGs, deploy the pipeline change, apply this, unpause.
-- No metadata rebuild is needed. Safe to re-run.
-- =============================================================================

BEGIN;

DROP TRIGGER IF EXISTS after_insert_nickel_main ON nickel_versioned.main;
DROP TRIGGER IF EXISTS after_update_nickel_main ON nickel_versioned.main;
DROP FUNCTION IF EXISTS after_insert_function_nickel_main();
DROP FUNCTION IF EXISTS after_update_function_nickel_main();

ALTER TABLE IF EXISTS nickel_versioned.main
    DROP COLUMN IF EXISTS ci_lower,
    DROP COLUMN IF EXISTS ci_upper;

ALTER TABLE IF EXISTS nickel_versioned.main_audit
    DROP COLUMN IF EXISTS ci_lower,
    DROP COLUMN IF EXISTS ci_upper;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-20_nickel_drop_ci')
ON CONFLICT (name) DO NOTHING;

COMMIT;
