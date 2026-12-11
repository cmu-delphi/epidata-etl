-- =============================================================================
-- drop fill_method from every versioned table, audit table and metadata table
--
-- fill_method is replaced by delphi_derived (docs/DERIVED.md). Every geo now has
-- one method (source or ave), so the label is a function of (signal, geo_type)
-- and no longer belongs in any key.
--
-- ORDER: there is no safe order with ingests running, so pause them. Old code
-- names fill_method in its INSERTs, so it fails once the column is gone. New
-- code omits it, so it fails while the column is still in the primary key
-- (NOT NULL) and because metadata.sql's ON CONFLICT targets no longer match
-- the old unique indexes. Do this instead:
--   1. Pause every ingest/backfill DAG and let running ones finish.
--   2. Apply this migration (psql -f, NOT --single-transaction; see below).
--   3. Deploy the new code and unpause.
--   4. Run the refresh_metadata_tables DAG for every table (see below).
-- Readers that select or filter on fill_method (the Epidata API, R notebooks)
-- break at step 2; switch them to delphi_derived first.
--
-- Pass 1 only reads: it raises (changing nothing) if removing fill_method would
-- make two rows share a key (same key columns,
-- report_ts_nominal_start and is_deleted). That scan reads every table in full.
-- Pass 2 changes one table at a time and COMMITs after each, so a failure
-- leaves earlier tables done and the rest untouched. It is safe to re-run:
-- tables that no longer have fill_method are skipped.
--
-- Per versioned table, pass 2 drops the primary key and every other index that
-- names fill_method, drops the column, then recreates them without it. The
-- recreated primary key and indexes are those initialize.sql and
-- build_versioning_indices create (keys minus fill_method), found from the
-- existing definitions so they follow whatever the table has. Partitioned
-- tables are handled on the parent; Postgres rebuilds the index on each
-- partition. The trigger functions (after_insert/after_update) list the columns
-- explicitly, so they are rewritten to drop fill_method. Audit tables just lose
-- the column and any index that named it (audit_indexed_keys, if built).
-- Triggers need not be disabled: DDL does not fire them.
--
-- LOCKS AND SIZE: DROP COLUMN is instant, but re-adding the primary key and the
-- indexes rebuilds them under an ACCESS EXCLUSIVE lock (the table is unreadable
-- meanwhile), taking hours on the largest tables, and the duplicate scan adds
-- to that. Run it in a maintenance window, and expect the biggest sources
-- (claims, nssp, nrevss) to dominate. A partitioned table rebuilds every
-- partition inside one statement. To split the work, restrict the schema filter
-- in both passes to one source at a time.
--
-- Metadata tables: the unique indexes of metadata_<table>_other_keys and
-- _coverage_crossref contain fill_method and are the ON CONFLICT targets of
-- metadata.sql, so they are rewritten here too (duplicates merged: other_keys
-- by distinct rows, coverage_crossref by min/max time_value). Because this
-- rewrites key columns, run the refresh_metadata_tables DAG afterwards for each
-- table (see AGENTS.md), so the metadata matches the versioned rows exactly.
-- =============================================================================

-- Pass 1: refuse to start if any table cannot lose the column safely.
DO $$
DECLARE
    t record;
    pk_cols text[];
    key_cols text;
    has_dups boolean;
BEGIN
    FOR t IN
        SELECT n.nspname AS schema_name, c.relname AS table_name, c.oid AS table_oid
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'fill_method' AND NOT a.attisdropped
        WHERE n.nspname LIKE '%\_versioned'
          AND c.relkind IN ('r', 'p')
          AND NOT c.relispartition
          AND c.relname NOT LIKE 'metadata\_%'
          AND c.relname NOT LIKE '%\_audit'
    LOOP
        SELECT array_agg(a.attname ORDER BY k.ord)
        INTO pk_cols
        FROM pg_constraint con
        CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
        JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
        WHERE con.conrelid = t.table_oid AND con.contype = 'p';

        IF pk_cols IS NULL THEN
            RAISE NOTICE '%.% has no primary key (backfill mode?): duplicates not checked; build_versioning_indices will fail if any exist',
                t.schema_name, t.table_name;
            CONTINUE;
        END IF;

        SELECT string_agg(quote_ident(col), ', ')
        INTO key_cols
        FROM unnest(pk_cols) AS col
        WHERE col <> 'fill_method';

        EXECUTE format(
            'SELECT EXISTS (SELECT 1 FROM %I.%I GROUP BY %s HAVING count(*) > 1)',
            t.schema_name, t.table_name, key_cols
        ) INTO has_dups;

        IF has_dups THEN
            RAISE EXCEPTION 'Dropping fill_method would create duplicate keys in %.% (key: %). Resolve them first.',
                t.schema_name, t.table_name, key_cols;
        END IF;
        RAISE NOTICE 'checked %.%: no duplicates without fill_method', t.schema_name, t.table_name;
    END LOOP;
END
$$;

-- Pass 2a: versioned tables (and their trigger functions), then their audit tables.
DO $$
DECLARE
    t record;
    r record;
    pk_cols text[];
    key_cols text;
    pk_name text;
    index_names text[];
    index_defs text[];
    i int;
    new_def text;
BEGIN
    FOR t IN
        SELECT n.nspname AS schema_name, c.relname AS table_name, c.oid AS table_oid
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'fill_method' AND NOT a.attisdropped
        WHERE n.nspname LIKE '%\_versioned'
          AND c.relkind IN ('r', 'p')
          AND NOT c.relispartition
          AND c.relname NOT LIKE 'metadata\_%'
        ORDER BY (c.relname LIKE '%\_audit'), n.nspname, c.relname
    LOOP
        -- The primary key (main tables only; audit tables have none).
        SELECT con.conname,
               array_agg(a.attname ORDER BY k.ord)
        INTO pk_name, pk_cols
        FROM pg_constraint con
        CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
        JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
        WHERE con.conrelid = t.table_oid AND con.contype = 'p'
        GROUP BY con.conname;

        -- Every other index that names fill_method, as definitions to recreate.
        -- The definition on a partitioned parent says ON ONLY; plain ON recurses.
        SELECT array_agg(i.indexname), array_agg(replace(i.indexdef, ' ON ONLY ', ' ON '))
        INTO index_names, index_defs
        FROM pg_indexes i
        WHERE i.schemaname = t.schema_name AND i.tablename = t.table_name
          AND i.indexdef ~ '\mfill_method\M'
          AND i.indexname IS DISTINCT FROM pk_name;

        IF pk_name IS NOT NULL THEN
            EXECUTE format('ALTER TABLE %I.%I DROP CONSTRAINT %I', t.schema_name, t.table_name, pk_name);
        END IF;
        FOR i IN 1 .. coalesce(array_length(index_names, 1), 0) LOOP
            EXECUTE format('DROP INDEX %I.%I', t.schema_name, index_names[i]);
        END LOOP;

        EXECUTE format('ALTER TABLE %I.%I DROP COLUMN fill_method', t.schema_name, t.table_name);

        IF pk_name IS NOT NULL THEN
            SELECT string_agg(quote_ident(col), ', ' ORDER BY ord)
            INTO key_cols
            FROM unnest(pk_cols) WITH ORDINALITY AS u(col, ord)
            WHERE col <> 'fill_method';
            EXECUTE format('ALTER TABLE %I.%I ADD CONSTRAINT %I PRIMARY KEY (%s)',
                           t.schema_name, t.table_name, pk_name, key_cols);
        END IF;

        FOR i IN 1 .. coalesce(array_length(index_names, 1), 0) LOOP
            new_def := regexp_replace(index_defs[i], '\mfill_method,\s*', '', 'g');
            new_def := regexp_replace(new_def, ',\s*fill_method\M', '', 'g');
            EXECUTE new_def;
        END LOOP;

        -- The audit triggers copy the columns by name; rewrite them without fill_method.
        FOR r IN
            SELECT pg_get_functiondef(tg.tgfoid) AS def
            FROM pg_trigger tg
            WHERE tg.tgrelid = t.table_oid AND NOT tg.tgisinternal
        LOOP
            new_def := regexp_replace(r.def, '\m(NEW_VERSION\.)?fill_method,\s*', '', 'g');
            IF new_def <> r.def THEN
                EXECUTE new_def;
            END IF;
        END LOOP;

        RAISE NOTICE 'dropped fill_method from %.%', t.schema_name, t.table_name;
        COMMIT;
    END LOOP;
END
$$;

-- Pass 2b: metadata tables. other_keys is a set of distinct rows; coverage_crossref
-- keeps the widest time range per remaining key.
DO $$
DECLARE
    t record;
    unique_name text;
    unique_def text;
    all_cols text;
    key_cols text;
BEGIN
    FOR t IN
        SELECT n.nspname AS schema_name, c.relname AS table_name
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'fill_method' AND NOT a.attisdropped
        WHERE n.nspname LIKE '%\_versioned'
          AND c.relkind IN ('r', 'p')
          AND c.relname ~ '^metadata_.+_(other_keys|coverage_crossref)$'
        ORDER BY n.nspname, c.relname
    LOOP
        SELECT i.indexname, i.indexdef
        INTO unique_name, unique_def
        FROM pg_indexes i
        WHERE i.schemaname = t.schema_name AND i.tablename = t.table_name
          AND i.indexdef ~ '\mUNIQUE\M' AND i.indexdef ~ '\mfill_method\M';

        -- Dropping the column drops the unique index that names it.
        EXECUTE format('ALTER TABLE %I.%I DROP COLUMN fill_method', t.schema_name, t.table_name);

        SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position)
        INTO all_cols
        FROM information_schema.columns
        WHERE table_schema = t.schema_name AND table_name = t.table_name;

        IF t.table_name LIKE '%\_coverage\_crossref' THEN
            SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position)
            INTO key_cols
            FROM information_schema.columns
            WHERE table_schema = t.schema_name AND table_name = t.table_name
              AND column_name NOT IN ('min_time_value', 'max_time_value');

            DROP TABLE IF EXISTS _metadata_merge;
            EXECUTE format(
                'CREATE TEMP TABLE _metadata_merge AS
                 SELECT %s, MIN(min_time_value) AS min_time_value, MAX(max_time_value) AS max_time_value
                 FROM %I.%I GROUP BY %s',
                key_cols, t.schema_name, t.table_name, key_cols);
            EXECUTE format('DELETE FROM %I.%I', t.schema_name, t.table_name);
            EXECUTE format('INSERT INTO %I.%I (%s, min_time_value, max_time_value) SELECT %s, min_time_value, max_time_value FROM _metadata_merge',
                           t.schema_name, t.table_name, key_cols, key_cols);
            DROP TABLE _metadata_merge;
        ELSE
            EXECUTE format(
                'DELETE FROM %1$I.%2$I WHERE ctid IN (
                     SELECT ctid FROM (
                         SELECT ctid, row_number() OVER (PARTITION BY %3$s) AS rn FROM %1$I.%2$I
                     ) d WHERE rn > 1)',
                t.schema_name, t.table_name, all_cols);
        END IF;

        IF unique_def IS NOT NULL THEN
            unique_def := regexp_replace(unique_def, '\mfill_method,\s*', '', 'g');
            unique_def := regexp_replace(unique_def, ',\s*fill_method\M', '', 'g');
            EXECUTE unique_def;
        END IF;

        RAISE NOTICE 'rebuilt key of %.% without fill_method', t.schema_name, t.table_name;
        COMMIT;
    END LOOP;
END
$$;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_drop_fill_method')
ON CONFLICT (name) DO NOTHING;
