# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "psycopg[binary]>=3.3.3",
#     "typer",
# ]
# ///
"""Driver for migration 2026-09-21_claims_fill_method_source (claims fill_method '' -> 'source' / 'zero').

Historical: a one-time workflow, applied on prod 2026-10-08 and kept for reference;
see tools/raw_fixes/README.md.

See include/sql/migrations/2026-09-21_claims_fill_method_source.sql for the intent. The
tables are billions of rows, so it walks ctid block ranges in small transactions,
drops the fill_method indexes first so they are rebuilt once instead of doubling,
and prints progress.

Only the FM_* constants are specific to claims. The batching, index rebuild, trial and
resume logic can be reused for other large-table backfills (e.g. as a generic
`etl pg batch-update`).

    uv run tools/raw_fixes/2026-10-08_claims_fill_method.py plan --profile prod
"""

import json
import sys
import time
from enum import Enum
from pathlib import Path
from typing import Optional

import typer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.etlkit.profiles import PROFILE_OPTION, Profile, get_conn

app = typer.Typer(no_args_is_help=True)


FM_SCHEMA = "claims_data_versioned"


FM_TABLES = ["inpatient_adm", "inpatient_adm_audit", "outpatient_ov", "outpatient_ov_audit"]


FM_CASE = "CASE WHEN geo_type IN ('county', 'hrr') THEN 'source' ELSE 'zero' END"


# Rows still to relabel: unlabelled rows, plus hrr rows ingested as 'zero' before hrr became 'source'.
FM_TODO = "(fill_method = '' OR (geo_type = 'hrr' AND fill_method = 'zero'))"


FM_PLAN_DIR = Path(__file__).parents[2] / "_local" / "migrations"


class MigrateMode(str, Enum):
    plan = "plan"
    trial = "trial"
    run = "run"


def _fm_table_info(cur, table: str) -> dict:
    cur.execute(
        "SELECT pg_get_userbyid(c.relowner), pg_relation_size(c.oid) / current_setting('block_size')::int, c.reltuples::bigint, "
        "pg_has_role(current_user, c.relowner, 'USAGE') "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relname = %s",
        (FM_SCHEMA, table),
    )
    # True heap block count from the file size; pg_class.relpages is a stale planner estimate.
    owner, relpages, reltuples, is_owner = cur.fetchone()
    # rds_superuser members can ALTER tables they do not own, so probe instead of trusting ownership.
    cur.execute("SAVEPOINT fm_probe")
    try:
        cur.execute(f"ALTER TABLE {FM_SCHEMA}.{table} DISABLE TRIGGER USER")
        can_alter = True
    except Exception:
        can_alter = False
    cur.execute("ROLLBACK TO SAVEPOINT fm_probe")
    cur.execute(
        "SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relname = %s AND NOT t.tgisinternal",
        (FM_SCHEMA, table),
    )
    return {
        "owner": owner,
        "is_owner": is_owner,
        "can_alter": can_alter,
        "relpages": relpages,
        "reltuples": reltuples,
        "triggers": cur.fetchone()[0],
    }


def _fm_index_defs(cur, table: str) -> list[dict]:
    """Indexes on `table` whose key includes fill_method, with the SQL to drop and recreate each."""
    cur.execute(
        "SELECT i.indexname, i.indexdef, x.indisprimary, pg_relation_size(x.indexrelid), "
        "  (SELECT pg_get_constraintdef(con.oid) FROM pg_constraint con WHERE con.conindid = x.indexrelid AND con.contype = 'p') "
        "FROM pg_indexes i JOIN pg_index x ON x.indexrelid = (i.schemaname || '.' || i.indexname)::regclass "
        "WHERE i.schemaname = %s AND i.tablename = %s AND i.indexdef LIKE '%%fill_method%%' "
        "ORDER BY x.indisprimary DESC, i.indexname",
        (FM_SCHEMA, table),
    )
    out = []
    for name, indexdef, is_primary, size, condef in cur.fetchall():
        if is_primary:
            drop = f"ALTER TABLE {FM_SCHEMA}.{table} DROP CONSTRAINT {name}"
            create = f"ALTER TABLE {FM_SCHEMA}.{table} ADD CONSTRAINT {name} {condef}"
        else:
            drop = f"DROP INDEX {FM_SCHEMA}.{name}"
            create = indexdef
        out.append({"name": name, "is_primary": is_primary, "size": size, "drop": drop, "create": create})
    return out


def _fm_index_snapshot(cur, table: str) -> list[tuple]:
    cur.execute(
        "SELECT i.indexname, pg_relation_size(x.indexrelid), x.indisvalid "
        "FROM pg_indexes i JOIN pg_index x ON x.indexrelid = (i.schemaname || '.' || i.indexname)::regclass "
        "WHERE i.schemaname = %s AND i.tablename = %s ORDER BY 1",
        (FM_SCHEMA, table),
    )
    return cur.fetchall()


def _fm_index_exists(cur, name: str) -> bool:
    cur.execute("SELECT 1 FROM pg_indexes WHERE schemaname = %s AND indexname = %s", (FM_SCHEMA, name))
    return cur.fetchone() is not None


def _fm_batch_sql(table: str, lo: int, hi: int) -> str:
    return (
        f"UPDATE {FM_SCHEMA}.{table} SET fill_method = {FM_CASE} "
        f"WHERE ctid >= '({lo},0)'::tid AND ctid < '({hi},0)'::tid AND {FM_TODO}"
    )


def _fm_print_notices(conn):
    for notice in conn.notices:
        typer.echo(notice.rstrip(), err=True)
    del conn.notices[:]


def _fmt_secs(s: float) -> str:
    s = int(s)
    return f"{s // 3600}h{(s % 3600) // 60:02d}m{s % 60:02d}s"


def _fm_walk(conn, table: str, relpages: int, batch_blocks: int, vacuum_every: int, start_block: int) -> int:
    """Relabel every row in ctid order, one autocommit UPDATE per block range. Returns rows updated."""
    cur = conn.cursor()
    total_rows = 0
    t0 = time.perf_counter()
    n_batches = 0
    lo = start_block
    while lo < relpages:
        hi = min(lo + batch_blocks, relpages)
        tb = time.perf_counter()
        cur.execute(_fm_batch_sql(table, lo, hi))
        rows = cur.rowcount
        total_rows += rows
        n_batches += 1
        elapsed = time.perf_counter() - t0
        blocks_done = hi - start_block
        rate = blocks_done / elapsed if elapsed else 0
        eta = (relpages - hi) / rate if rate else float("nan")
        print(
            f"[{table}] blocks {hi:,}/{relpages:,} ({100 * hi / relpages:5.2f}%)  "
            f"batch {rows:,} rows in {time.perf_counter() - tb:.1f}s  "
            f"total {total_rows:,} rows  {total_rows / elapsed:,.0f} rows/s  "
            f"elapsed {_fmt_secs(elapsed)}  ETA {_fmt_secs(eta)}",
            flush=True,
        )
        if vacuum_every and n_batches % vacuum_every == 0:
            tv = time.perf_counter()
            # Plain VACUUM: pages only become all-visible once dead line pointers are gone,
            # so INDEX_CLEANUP OFF would make every later pass rescan the whole prefix.
            cur.execute(f"VACUUM {FM_SCHEMA}.{table}")
            _fm_print_notices(conn)
            print(f"[{table}] VACUUM {time.perf_counter() - tv:.1f}s", flush=True)
        lo = hi
    return total_rows


def _fm_trial_once(conn, table: str, lo: int, hi: int, drop_indexes: bool, has_triggers: bool) -> None:
    """Time one batch inside a transaction that is always rolled back."""
    label = "WITHOUT fill_method indexes" if drop_indexes else "WITH indexes"
    print(f"\n=== trial: {table} blocks [{lo:,}, {hi:,}) {label} ===")
    cur = conn.cursor()
    before = _fm_index_snapshot(cur, table)
    conn.rollback()
    try:
        cur.execute("SET LOCAL lock_timeout = '60s'")
        if has_triggers:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{table} DISABLE TRIGGER USER")
        if drop_indexes:
            for idx in _fm_index_defs(cur, table):
                t = time.perf_counter()
                cur.execute(idx["drop"])
                print(f"  {idx['drop']}  ({time.perf_counter() - t:.2f}s)")
        t = time.perf_counter()
        cur.execute("EXPLAIN (ANALYZE, BUFFERS, WAL) " + _fm_batch_sql(table, lo, hi))
        plan = [r[0] for r in cur.fetchall()]
        wall = time.perf_counter() - t
        print("\n".join("  " + line for line in plan))
        print(f"  wall clock: {wall:.1f}s")
    finally:
        conn.rollback()
    after = _fm_index_snapshot(cur, table)
    conn.rollback()
    # Rolled-back index inserts still occupy pages, so sizes may grow a little; names and validity must not change.
    if [(n, v) for n, _, v in before] != [(n, v) for n, _, v in after]:
        typer.echo(f"!!! index set changed after rollback on {table}:\n  {before}\n  {after}", err=True)
        raise typer.Exit(2)
    print(f"  rollback verified: {len(after)} indexes present and valid")
    for (n, b, _), (_, a, _) in zip(before, after):
        if a != b:
            print(f"    {n}: {(a - b) / 2**20:+.1f} MB")


@app.command("claims-fill-method")
def claims_fill_method(
    mode: MigrateMode = typer.Argument(
        ..., help="plan: print what would run. trial: timed rolled-back batches. run: do it."
    ),
    profile: Profile = PROFILE_OPTION,
    tables: list[str] = typer.Option(FM_TABLES, "--table", help="Tables to process (repeatable). Default: all four."),
    batch_blocks: int = typer.Option(20_000, help="Heap blocks per UPDATE transaction (8 kB each)."),
    vacuum_every: int = typer.Option(100, help="VACUUM after this many batches (0 = never)."),
    start_block: int = typer.Option(0, help="Resume a run from this heap block."),
    keep_indexes: bool = typer.Option(
        False, help="Do not drop/rebuild the fill_method indexes (much slower, ~2x index growth)."
    ),
    take_ownership: bool = typer.Option(
        False, help="ALTER TABLE ... OWNER TO current role first, so VACUUM is not skipped."
    ),
    final_owner: Optional[str] = typer.Option(
        None, help="Hand each table to this role once it is done (e.g. postgres)."
    ),
    yes: bool = typer.Option(False, "--yes", help="Skip the confirmation prompt in run mode."),
):
    """Migration 2026-09-21_claims_fill_method_source: rewrite claims fill_method '' -> 'source'/'zero' in resumable ctid batches.

    Also relabels hrr rows ingested as 'zero' to 'source'. Only rows matching FM_TODO are updated, so a batch is idempotent and a killed run
    resumes with --start-block. Index definitions are saved to _local/migrations/ before dropping.
    """
    conn = get_conn(profile)
    conn.autocommit = False
    cur = conn.cursor()

    infos = {t: _fm_table_info(cur, t) for t in tables}
    idx_defs = {t: _fm_index_defs(cur, t) for t in tables}
    conn.rollback()
    # On a resume the indexes are already dropped, so merge in the definitions saved by the first run.
    for t in tables:
        plan_path = FM_PLAN_DIR / f"0012_{t}_indexes.json"
        if plan_path.exists():
            live = {d["name"] for d in idx_defs[t]}
            saved = [d for d in json.loads(plan_path.read_text()) if d["name"] not in live]
            if saved:
                print(f"{t}: {len(saved)} index definition(s) loaded from {plan_path}")
                idx_defs[t] = idx_defs[t] + saved

    print(
        f"profile={profile.value}  mode={mode.value}  batch_blocks={batch_blocks} ({batch_blocks * 8 // 1024} MB)  vacuum_every={vacuum_every}"
    )
    blocked = []
    for t in tables:
        i = infos[t]
        print(
            f"\n{FM_SCHEMA}.{t}: owner={i['owner']} owned_by_me={i['is_owner']} can_alter={i['can_alter']} "
            f"relpages={i['relpages']:,} rows~{i['reltuples']:,} triggers={i['triggers']} "
            f"batches={-(-i['relpages'] // batch_blocks):,}"
        )
        for idx in idx_defs[t]:
            print(f"  {'PK ' if idx['is_primary'] else 'idx'} {idx['name']}  {idx['size'] / 2**30:,.1f} GB")
        if not i["can_alter"]:
            blocked.append(t)
            print("  !! this role cannot ALTER the table (DISABLE TRIGGER / DROP INDEX)")
        elif not i["is_owner"]:
            print("  !  not owner: VACUUM would silently skip this table unless --take-ownership")
    print(f"\nbatch SQL: {_fm_batch_sql(tables[0], 0, batch_blocks)}")

    if mode == MigrateMode.plan:
        conn.close()
        return

    if mode == MigrateMode.trial:
        t = tables[0]
        i = infos[t]
        mid = i["relpages"] // 2
        _fm_trial_once(conn, t, mid, mid + batch_blocks, drop_indexes=False, has_triggers=bool(i["triggers"]))
        if not keep_indexes:
            lo = mid + 3 * batch_blocks
            _fm_trial_once(conn, t, lo, lo + batch_blocks, drop_indexes=True, has_triggers=bool(i["triggers"]))
        conn.close()
        return

    if blocked:
        typer.echo(f"Refusing to run: this role cannot ALTER {blocked}.", err=True)
        raise typer.Exit(1)
    if not yes and not typer.confirm(
        f"Run migration 2026-09-21_claims_fill_method_source on profile '{profile.value}' for {tables}?"
    ):
        raise typer.Exit(1)

    conn.autocommit = True
    cur = conn.cursor()
    FM_PLAN_DIR.mkdir(parents=True, exist_ok=True)
    for t in tables:
        i = infos[t]
        plan_path = FM_PLAN_DIR / f"0012_{t}_indexes.json"
        if idx_defs[t]:
            plan_path.write_text(json.dumps(idx_defs[t], indent=2))
        print(f"\n##### {t}: {len(idx_defs[t])} index definitions saved to {plan_path}")

        if take_ownership and not i["is_owner"]:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{t} OWNER TO CURRENT_USER")
            print(f"[{t}] owner changed from {i['owner']} to current role")
        if i["triggers"]:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{t} DISABLE TRIGGER USER")
            print(f"[{t}] triggers disabled")
        # A start block past the heap means the walk is already done: rebuild only, never drop.
        if not keep_indexes and start_block < i["relpages"]:
            for idx in idx_defs[t]:
                if _fm_index_exists(cur, idx["name"]):
                    cur.execute(idx["drop"])
                    print(f"[{t}] {idx['drop']}")
                else:
                    print(f"[{t}] already gone: {idx['name']}")

        rows = _fm_walk(conn, t, i["relpages"], batch_blocks, vacuum_every, start_block)
        print(f"[{t}] walk done: {rows:,} rows relabelled")

        if not keep_indexes:
            # Bigger sort memory for the one-off rebuilds; the server default is ~254 MB.
            cur.execute("SET maintenance_work_mem = '2GB'")
            for idx in idx_defs[t]:
                if _fm_index_exists(cur, idx["name"]):
                    print(f"[{t}] already present: {idx['name']}")
                    continue
                tc = time.perf_counter()
                print(f"[{t}] {idx['create']} ...", flush=True)
                cur.execute(idx["create"])
                print(f"[{t}]   built in {_fmt_secs(time.perf_counter() - tc)}")
        if i["triggers"]:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{t} ENABLE TRIGGER USER")
            print(f"[{t}] triggers enabled")

        tv = time.perf_counter()
        cur.execute(f"VACUUM (ANALYZE) {FM_SCHEMA}.{t}")
        _fm_print_notices(conn)
        print(f"[{t}] VACUUM (ANALYZE) {_fmt_secs(time.perf_counter() - tv)}")
        if final_owner:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{t} OWNER TO {final_owner}")
            print(f"[{t}] owner set to {final_owner}")
        tc = time.perf_counter()
        cur.execute(f"SELECT count(*) FROM {FM_SCHEMA}.{t} WHERE {FM_TODO}")
        print(
            f"[{t}] remaining rows to relabel: {cur.fetchone()[0]}  (full scan, {_fmt_secs(time.perf_counter() - tc)})"
        )
    conn.close()


if __name__ == "__main__":
    app()
