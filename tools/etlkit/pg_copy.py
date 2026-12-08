"""Copy the rows of one table that match a WHERE clause from one Postgres server to another.

The target rows that match the clause are replaced in one transaction. The user triggers of the
target table are disabled during the load, so versioning triggers do not rewrite the copied rows.
Values move with binary COPY, so they are bit-identical on both sides.
"""

from dataclasses import dataclass

from psycopg import IsolationLevel, sql


@dataclass(frozen=True)
class SliceSummary:
    """Row count and an order-independent hash of the rows of a slice."""

    rows: int
    digest: int


def table_identifier(table: str) -> sql.Identifier:
    schema, _, name = table.partition(".")
    if not name:
        raise ValueError(f"Table must be schema-qualified: {table}")
    return sql.Identifier(schema, name)


def table_columns(conn, table: str) -> dict[str, str]:
    """Return the column names and types of TABLE, in table order."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
            "WHERE attrelid = to_regclass(%s) AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
            (table,),
        )
        columns = dict(cur.fetchall())
    if not columns:
        raise ValueError(f"No such table: {table}")
    return columns


def column_mismatches(source: dict[str, str], target: dict[str, str]) -> list[str]:
    """Return a message for each source column that the target does not have with the same type."""
    return [
        f"{name}: source {kind}, target {target.get(name, 'missing')}"
        for name, kind in source.items()
        if target.get(name) != kind
    ]


def unusual_triggers(conn, table: str) -> list[str]:
    """Return the user triggers of TABLE that are not in the ordinary enabled mode.

    The copy enables all user triggers again with ENABLE TRIGGER USER, which would change these triggers.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT tgname, tgenabled FROM pg_trigger "
            "WHERE tgrelid = to_regclass(%s) AND NOT tgisinternal AND tgenabled <> 'O' ORDER BY tgname",
            (table,),
        )
        return [f"{name} (tgenabled {mode})" for name, mode in cur.fetchall()]


def advance_sequences(cur, table: str) -> None:
    """Move each sequence that a column of TABLE uses forward to the largest value in the column.

    COPY writes explicit values and does not call nextval, so the sequence can stay below the copied IDs.
    A sequence never moves backward.
    """
    cur.execute(
        "SELECT attname, pg_get_serial_sequence(%(table)s, attname) FROM pg_attribute "
        "WHERE attrelid = to_regclass(%(table)s) AND attnum > 0 AND NOT attisdropped "
        "AND pg_get_serial_sequence(%(table)s, attname) IS NOT NULL",
        {"table": table},
    )
    for column, sequence in cur.fetchall():
        cur.execute(
            sql.SQL(
                "SELECT setval(%(sequence)s, max_value) FROM (SELECT max({column}) AS max_value FROM {table}) AS table_max "
                "WHERE max_value > coalesce(pg_sequence_last_value(%(sequence)s::regclass), 0)"
            ).format(column=sql.Identifier(column), table=table_identifier(table)),
            {"sequence": sequence},
        )


def slice_summary(conn, table: str, where: str, columns: list[str]) -> SliceSummary:
    """Count the rows of TABLE that match WHERE, and sum a 60-bit hash of each row's text.

    The sum does not depend on row order, and it needs no sort and no large string.
    The session uses UTC and ISO dates, so that the row text is the same on both servers.
    """
    with conn.cursor() as cur:
        cur.execute("SET LOCAL TimeZone = 'UTC'")
        cur.execute("SET LOCAL DateStyle = 'ISO, YMD'")
        row_text = sql.SQL("ROW({})::text").format(sql.SQL(", ").join(map(sql.Identifier, columns)))
        cur.execute(
            sql.SQL(
                "SELECT count(*), coalesce(sum(('x' || substr(md5({row_text}), 1, 15))::bit(60)::bigint::numeric), 0) "
                "FROM {table} WHERE {where}"
            ).format(row_text=row_text, table=table_identifier(table), where=sql.SQL(where))
        )
        rows, digest = cur.fetchone()
    return SliceSummary(rows=rows, digest=int(digest))


def count_rows(conn, table: str, where: str) -> int:
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SELECT count(*) FROM {} WHERE {}").format(table_identifier(table), sql.SQL(where)))
        return cur.fetchone()[0]


def copy_slice(source_conn, target_conn, table: str, where: str) -> tuple[int, SliceSummary]:
    """Replace the rows of TABLE that match WHERE on the target with those of the source.

    The source is read in one read-only REPEATABLE READ transaction, so that the copy and its
    summary see the same snapshot; the source connection gets its isolation level and read-only
    setting back after. The target transaction commits only when the copied slice has the same
    summary as the source slice; otherwise it rolls back and raises RuntimeError.
    Returns the number of target rows deleted and the summary of the copied slice.
    """
    source_columns = table_columns(source_conn, table)
    mismatches = column_mismatches(source_columns, table_columns(target_conn, table))
    if mismatches:
        raise ValueError("Source and target columns differ:\n  " + "\n  ".join(mismatches))
    triggers = unusual_triggers(target_conn, table)
    if triggers:
        raise ValueError(
            "Target has user triggers that are not in the ordinary enabled mode:\n  " + "\n  ".join(triggers)
        )
    columns = list(source_columns)
    column_list = sql.SQL(", ").join(map(sql.Identifier, columns))
    identifier = table_identifier(table)

    source_conn.rollback()
    saved_isolation, saved_read_only = source_conn.isolation_level, source_conn.read_only
    source_conn.isolation_level = IsolationLevel.REPEATABLE_READ
    source_conn.read_only = True
    target_conn.rollback()
    try:
        with source_conn.transaction(), target_conn.transaction():
            source_cur = source_conn.cursor()
            target_cur = target_conn.cursor()
            target_cur.execute(sql.SQL("ALTER TABLE {} DISABLE TRIGGER USER").format(identifier))
            target_cur.execute(sql.SQL("DELETE FROM {} WHERE {}").format(identifier, sql.SQL(where)))
            deleted = target_cur.rowcount
            read = sql.SQL("COPY (SELECT {} FROM {} WHERE {}) TO STDOUT (FORMAT BINARY)").format(
                column_list, identifier, sql.SQL(where)
            )
            write = sql.SQL("COPY {} ({}) FROM STDIN (FORMAT BINARY)").format(identifier, column_list)
            with source_cur.copy(read) as reader, target_cur.copy(write) as writer:
                for block in reader:
                    writer.write(block)
            target_cur.execute(sql.SQL("ALTER TABLE {} ENABLE TRIGGER USER").format(identifier))
            advance_sequences(target_cur, table)

            source_summary = slice_summary(source_conn, table, where, columns)
            target_summary = slice_summary(target_conn, table, where, columns)
            if source_summary != target_summary:
                raise RuntimeError(
                    f"Copied slice differs from the source (source {source_summary}, target {target_summary}); rolled back."
                )
    finally:
        source_conn.isolation_level, source_conn.read_only = saved_isolation, saved_read_only
    return deleted, source_summary
