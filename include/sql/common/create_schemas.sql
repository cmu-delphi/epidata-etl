-- Double-checked locking: the common case is that every schema already exists,
-- so we check first and return early, avoiding the global advisory lock entirely.
-- Only when a schema is missing do we serialize creation via pg_advisory_xact_lock
-- (transaction-scoped, releases automatically) to prevent CREATE SCHEMA races
-- across DAGs. The CREATE ... IF NOT EXISTS after locking handles a concurrent
-- creator that won the race while we waited on the lock.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = '{{ params.pipeline_id }}')
{% if params.versioning_schema %}
        AND EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = '{{ params.pipeline_id }}_versioned')
        AND EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = '{{ params.versioning_schema }}')
{% endif %}
    THEN
        RETURN;
    END IF;

    PERFORM pg_advisory_xact_lock(hashtext('delphi_create_schemas'));

    CREATE SCHEMA IF NOT EXISTS {{ params.pipeline_id }};
{% if params.versioning_schema %}
    CREATE SCHEMA IF NOT EXISTS {{ params.pipeline_id }}_versioned;
    CREATE SCHEMA IF NOT EXISTS {{ params.versioning_schema }};
{% endif %}
END
$$;
