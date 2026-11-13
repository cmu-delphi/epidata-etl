import typer


def print_query_result(conn, cur) -> None:
    """Print a cursor's result as an aligned table, or its row count for statements without one."""
    # Surface WARNINGs (e.g. non-owner VACUUM/ANALYZE silently skips the table).
    for notice in conn.notices:
        typer.echo(notice.rstrip(), err=True)
    conn.notices.clear()
    if cur.description is None:
        print(f"{cur.rowcount} row(s) affected.")
        return
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    if not rows:
        print("(no rows)")
        return
    widths = [max(len(str(c)), max((len(str(r[i])) for r in rows), default=0)) for i, c in enumerate(cols)]
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    print(fmt.format(*cols))
    print("  ".join("-" * w for w in widths))
    for row in rows:
        print(fmt.format(*[str(v) for v in row]))
