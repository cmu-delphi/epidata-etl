"""Tests for include/sql/common/versioning/compress_versions.sql, run through tools/etlkit/compress_versions.py.

Orphaned pipeline_runs rows at later nominal times make every ingest insert closed
rows, which is the damage compress_versions.sql repairs. Each in-order scenario is ingested
clean and with orphans; compressing the damaged table must give the clean one.
Compressing a clean table must keep every as-of answer.
"""

from typing import cast

import polars as pl
import pytest

from ..conftest import get_table_data, get_table_data_query
from .test_versioning_scenarios import (  # noqa: F401 - clean_data and versioning_schema are fixtures
    SCENARIOS,
    SHARED_PARAMS,
    Scenario,
    clean_data,
    run_insert_procedure,
    versioning_schema,
)
from tools.etlkit.compress_versions import compress_signal, sample_chains
from tools.etlkit.versioned import describe_table

PARAMS = SHARED_PARAMS["params"]
TABLE = f"{PARAMS['dag_schema']}_versioned.{PARAMS['version_table_name']}"
AUDIT = f"{TABLE}_audit"
RUNS = f"{PARAMS['pipeline_run_schema']}.pipeline_runs"
OPERATIONS = f"{PARAMS['pipeline_run_schema']}.table_operations"
CHAIN_COLUMNS = ["key", "report_ts_nominal_start", "report_ts_nominal_end", "value", "report_ts_actual"]

# Damage needs strictly increasing nominal times: a same-nominal re-pull under
# orphans hits the primary key, so the damaged ingest itself fails.
IN_ORDER = [
    scenario
    for scenario in SCENARIOS
    if all(a.report_ts_nominal < b.report_ts_nominal for a, b in zip(scenario.files, scenario.files[1:]))
]
# far_future: every row closes at one far later run, so the rows overlap.
# interleaved: each row closes half a day after its start, so the chain has gaps.
ORPHAN_LAYOUTS = ["far_future", "interleaved"]


def ingest(pg_hook, scenario: Scenario, **extra_params) -> None:
    params = {"params": PARAMS | extra_params}
    for file_info in scenario.files:
        run_insert_procedure(pg_hook, file_info.path, params, file_info.report_ts_nominal, file_info.report_ts_actual)


def insert_orphans(pg_hook, scenario: Scenario, layout: str) -> None:
    if layout == "far_future":
        nominals = ["2099-01-01"]
    else:
        nominals = [f"{file_info.report_ts_nominal} 12:00" for file_info in scenario.files]
    for nominal in nominals:
        pg_hook.run(
            f"""
            INSERT INTO {RUNS} (report_ts_nominal, report_ts_actual, started_at, finished_at, dag_name, version_table_name)
            VALUES ('{nominal}', '{nominal}', '{nominal}', '{nominal}', '{PARAMS['dag_schema']}', '{PARAMS['version_table_name']}')
            """
        )


def reset(pg_hook) -> None:
    pg_hook.run(f"TRUNCATE {TABLE}, {AUDIT}, {RUNS}, {OPERATIONS} CASCADE")


def snapshot(pg_hook, table: str, columns: list[str] | None = None) -> pl.DataFrame:
    frame = cast("pl.DataFrame", get_table_data(pg_hook, table, "polars"))
    return frame.select(columns or frame.columns).sort(pl.all())


def describe(pg_hook):
    with pg_hook.get_conn().cursor() as cur:
        schema, name = TABLE.split(".")
        return describe_table(cur, schema, name)


def compress(pg_hook, *, dry_run: bool) -> dict[str, int]:
    return compress_signal(
        pg_hook.get_conn(),
        describe(pg_hook),
        None,
        dry_run=dry_run,
        userid="pytest_user",
        pipeline_run_schema=PARAMS["pipeline_run_schema"],
    )


@pytest.mark.parametrize("layout", ORPHAN_LAYOUTS)
@pytest.mark.parametrize("scenario", IN_ORDER, ids=[scenario.name for scenario in IN_ORDER])
def test_compress_repairs_orphan_damage(pg_hook_delphi, scenario: Scenario, layout: str):
    ingest(pg_hook_delphi, scenario)
    expected = snapshot(pg_hook_delphi, TABLE, CHAIN_COLUMNS)
    reset(pg_hook_delphi)

    insert_orphans(pg_hook_delphi, scenario, layout)
    ingest(pg_hook_delphi, scenario, allow_ledger_mismatch=True)
    damaged = snapshot(pg_hook_delphi, TABLE)
    assert not damaged.select(CHAIN_COLUMNS).sort(pl.all()).equals(expected), "orphans did not damage the chain"
    audit_before = snapshot(pg_hook_delphi, AUDIT)

    with pg_hook_delphi.get_conn().cursor() as cur:
        sampled = sample_chains(cur, describe(pg_hook_delphi), 100.0, 0)
    pg_hook_delphi.get_conn().rollback()

    dry_counts = compress(pg_hook_delphi, dry_run=True)
    assert snapshot(pg_hook_delphi, TABLE).equals(damaged), "dry run must not change anything"

    counts = compress(pg_hook_delphi, dry_run=False)
    assert counts == dry_counts
    assert counts["kept"] == len(expected)
    assert counts["deleted"] == len(damaged) - len(expected)
    assert sum(kept for _, _, kept, _ in sampled) == pytest.approx(counts["kept"])
    assert sum(updated for _, _, _, updated in sampled) == pytest.approx(counts["updated"])
    assert snapshot(pg_hook_delphi, TABLE, CHAIN_COLUMNS).equals(expected)
    assert snapshot(pg_hook_delphi, AUDIT).equals(audit_before), "compress-versions must not write audit rows"

    operations = get_table_data_query(
        pg_hook_delphi, f"SELECT operation, params, counts, userid FROM {OPERATIONS}", "records"
    )
    assert operations == [("compress_versions", {"signal": None}, counts, "pytest_user")], (
        "the dry run must not log; the apply must log its counts once"
    )


def boundaries(frame: pl.DataFrame) -> set:
    return set(frame["report_ts_nominal_start"]) | set(frame["report_ts_nominal_end"].drop_nulls())


def as_of_answers(frame: pl.DataFrame, at: set) -> set[tuple]:
    """(key, timestamp, value) for each timestamp in at: what as-of queries return."""
    return {
        (row["key"], boundary, row["value"])
        for boundary in at
        for row in frame.iter_rows(named=True)
        if row["report_ts_nominal_start"] <= boundary
        and (row["report_ts_nominal_end"] is None or boundary < row["report_ts_nominal_end"])
    }


@pytest.mark.parametrize("scenario", SCENARIOS, ids=[scenario.name for scenario in SCENARIOS])
def test_compress_keeps_clean_ingest_answers(pg_hook_delphi, scenario: Scenario):
    """A clean ingest only changes where a same-nominal patch left equal adjacent rows, and keeps every as-of answer."""
    ingest(pg_hook_delphi, scenario)
    before = snapshot(pg_hook_delphi, TABLE)

    counts = compress(pg_hook_delphi, dry_run=False)
    after = snapshot(pg_hook_delphi, TABLE)

    at = boundaries(before) | boundaries(after)
    assert as_of_answers(after, at) == as_of_answers(before, at)
    if counts["deleted"] == 0:
        assert counts["updated"] == 0
        assert after.equals(before)
