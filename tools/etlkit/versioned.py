"""Catalog introspection for `<schema>_versioned.<table>` tables.

The key and value columns are read from the live table (its primary key and its other
columns), so callers do not need the DAG's versioning params.
"""

from dataclasses import dataclass

# Versioning bookkeeping columns: neither key nor value.
VERSION_COLUMNS = {
    "report_ts_nominal_start",
    "report_ts_nominal_end",
    "pipeline_run_id",
    "report_ts_actual",
    "is_deleted",
    "comments",
}
FLOAT_TYPES = {"double precision", "real", "numeric"}


@dataclass
class VersionedTable:
    schema: str
    name: str
    key_columns: list[str]
    value_columns: dict[str, str]

    @property
    def qualified(self) -> str:
        return f"{self.schema}.{self.name}"

    @property
    def dag_schema(self) -> str:
        return self.schema.removesuffix("_versioned")

    @property
    def has_signal(self) -> bool:
        return "signal" in self.key_columns

    @property
    def float_value_columns(self) -> set[str]:
        return {column for column, data_type in self.value_columns.items() if data_type in FLOAT_TYPES}


def discover_tables(cur) -> list[tuple[str, str]]:
    """Return (schema, table) for every versioned main table, without audit, metadata or partition tables."""
    cur.execute(
        r"""
        SELECT c.table_schema, c.table_name
        FROM information_schema.columns AS c
        JOIN information_schema.tables AS t USING (table_schema, table_name)
        WHERE c.table_schema LIKE '%\_versioned'
          AND c.table_name NOT LIKE '%\_audit'
          AND c.table_name NOT LIKE 'metadata\_%'
          AND c.column_name = 'report_ts_nominal_end'
          AND t.table_type = 'BASE TABLE'
          AND NOT EXISTS (SELECT 1 FROM pg_inherits AS inh
                          WHERE inh.inhrelid = format('%I.%I', c.table_schema, c.table_name)::regclass)
        ORDER BY c.table_schema, c.table_name
        """
    )
    return cur.fetchall()


def describe_table(cur, schema: str, name: str) -> VersionedTable:
    """Read the key columns from the primary key and the value columns from the rest."""
    qualified = f"{schema}.{name}"
    cur.execute(
        """
        SELECT att.attname
        FROM pg_index AS idx
        JOIN pg_attribute AS att ON att.attrelid = idx.indrelid AND att.attnum = ANY(idx.indkey::int2[])
        WHERE idx.indrelid = %s::regclass AND idx.indisprimary
        ORDER BY array_position(idx.indkey::int2[], att.attnum)
        """,
        (qualified,),
    )
    key_columns = [row[0] for row in cur.fetchall() if row[0] not in VERSION_COLUMNS]
    if not key_columns:
        raise LookupError(f"{qualified} has no primary key (backfill not finalized?)")
    cur.execute(
        """
        SELECT column_name, data_type FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position
        """,
        (schema, name),
    )
    value_columns = {
        column: data_type
        for column, data_type in cur.fetchall()
        if column not in VERSION_COLUMNS and column not in key_columns
    }
    return VersionedTable(schema, name, key_columns, value_columns)


def estimated_rows(cur, table: VersionedTable) -> int:
    """Planner row estimate (reltuples), summed over partitions."""
    cur.execute(
        """
        SELECT coalesce(sum(greatest(cls.reltuples, 0)), 0)::bigint
        FROM pg_class AS cls
        WHERE cls.oid = %s::regclass
           OR cls.oid IN (SELECT inhrelid FROM pg_inherits WHERE inhparent = %s::regclass)
        """,
        (table.qualified, table.qualified),
    )
    return cur.fetchone()[0]


def sample_percent(est_rows: int, target_rows: int) -> float:
    """TABLESAMPLE percent that returns about target_rows rows."""
    return 100.0 if est_rows <= target_rows else max(100.0 * target_rows / est_rows, 1e-4)
