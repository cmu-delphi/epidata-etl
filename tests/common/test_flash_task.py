"""Postgres test of the flash task's I/O (flash_task.py).

tests/common/test_flash.py covers the algorithm. This file covers what the
task reads from a versioned table and a crosswalk, and the tables it publishes.
"""

import datetime as dt

import polars as pl
import pytest
from airflow.sdk.exceptions import AirflowSkipException

from dags.common.pipeline.utils.flash import FlashConfig, FlashSource
from dags.common.pipeline.utils.flash_task import make_flash_task, score_source
from tests.conftest import get_table_data

PIPELINE = "flash_test"
CROSSWALK = "geomap.crosswalk_flash_test"
STATES = {"s1": "h1", "s2": "h1", "s3": "h2", "s4": "h2", "s5": "h3", "s6": "h3"}
WEEKS = [dt.date(2024, 1, 6) + dt.timedelta(weeks=ii) for ii in range(12)]
SPIKE_WEEK = WEEKS[9]

SOURCE = FlashSource(
    pipeline_id=PIPELINE,
    sibling_parents={"state": "hhs", "hhs": None},
    extra_key_cols=["age_group"],
    excluded_fill_methods=["zero"],
    config=FlashConfig(
        step_days=7, windows=(1, 2), history_days=70, scoring_days=28, backfill_geo_types=["state"], rng_seed=1
    ),
)


@pytest.fixture(autouse=True)
def _schemas(pg_hook_delphi):
    pg_hook_delphi.run(f"""
        DROP SCHEMA IF EXISTS {PIPELINE} CASCADE;
        DROP SCHEMA IF EXISTS {PIPELINE}_versioned CASCADE;
        CREATE SCHEMA {PIPELINE};
        CREATE SCHEMA {PIPELINE}_versioned;
        CREATE SCHEMA IF NOT EXISTS geomap;
    """)
    yield
    pg_hook_delphi.run(f"""
        DROP SCHEMA IF EXISTS {PIPELINE} CASCADE;
        DROP SCHEMA IF EXISTS {PIPELINE}_versioned CASCADE;
        DROP TABLE IF EXISTS {CROSSWALK}_pairs;
        DROP TABLE IF EXISTS {CROSSWALK}_geo_pop;
    """)


def _seed_crosswalk(pg_hook):
    """s1 also overlaps h2 with a smaller population; h1 must win. HHS has no population."""
    pairs = pl.DataFrame(
        {
            "from_type": ["state"] * 7,
            "from_val": [*STATES, "s1"],
            "to_type": ["hhs"] * 7,
            "to_val": [*STATES.values(), "h2"],
            "pop": [1000] * 6 + [10],
        }
    )
    pg_hook.write_polars_df_to_postgres(
        pairs,
        f"{CROSSWALK}_pairs",
        schema_types={"from_type": "text", "from_val": "text", "to_type": "text", "to_val": "text", "pop": "bigint"},
        mode="drop-create",
    )
    geo_pop = pl.DataFrame({"geo_type": ["state"] * 6, "geo_val": list(STATES), "pop": [1000] * 6})
    pg_hook.write_polars_df_to_postgres(
        geo_pop,
        f"{CROSSWALK}_geo_pop",
        schema_types={"geo_type": "text", "geo_val": "text", "pop": "bigint"},
        mode="drop-create",
    )


def _stream(signal, geo_type, geo_value, age_group, values, *, fill_method="source", ended=False, deleted=False):
    return [
        {
            "report_ts_nominal_start": dt.datetime(2024, 4, 1),
            "report_ts_nominal_end": dt.datetime(2024, 4, 2) if ended else None,
            "signal": signal,
            "geo_type": geo_type,
            "geo_value": geo_value,
            "age_group": age_group,
            "fill_method": fill_method,
            "time_value": week,
            "value": value,
            "is_deleted": deleted,
        }
        for week, value in zip(WEEKS, values, strict=True)
    ]


def _seed_versioned(pg_hook, *, spike_state="s2"):
    """Flat streams with a small per-geo wobble; one state/age stream spikes in SPIKE_WEEK."""
    rows = []
    for index, state in enumerate(STATES):
        for age_group in ("young", "old"):
            values = [10.0 + 0.01 * index * (ii % 2) for ii in range(len(WEEKS))]
            if state == spike_state and age_group == "young":
                values[WEEKS.index(SPIKE_WEEK)] = 500.0
            rows += _stream("visits", "state", state, age_group, values)
    for index, hhs in enumerate(("h1", "h2", "h3")):
        values = [10.0 + 0.01 * index * (ii % 2) for ii in range(len(WEEKS))]
        rows += _stream("visits", "hhs", hhs, "young", values, fill_method="ave")
        # Rows that the task must not read.
        rows += _stream("visits", "hhs", hhs, "young", [0.0] * len(WEEKS), fill_method="zero")
    rows += _stream("visits", "nation", "us", "young", [10.0] * len(WEEKS))
    rows += _stream("visits", "state", "s3", "old", [9999.0] * len(WEEKS), ended=True)
    rows += _stream("visits", "state", "s4", "old", [9999.0] * len(WEEKS), deleted=True)
    pg_hook.write_polars_df_to_postgres(
        pl.DataFrame(rows, schema_overrides={"report_ts_nominal_end": pl.Datetime}),
        f"{PIPELINE}_versioned.main",
        schema_types={
            "report_ts_nominal_start": "timestamp",
            "report_ts_nominal_end": "timestamp",
            "signal": "text",
            "geo_type": "text",
            "geo_value": "text",
            "age_group": "text",
            "fill_method": "text",
            "time_value": "date",
            "value": "double precision",
            "is_deleted": "boolean",
        },
        mode="drop-create",
    )


def _tables(pg_hook) -> list[str]:
    return sorted(
        row[0] for row in pg_hook.get_records(f"SELECT tablename FROM pg_tables WHERE schemaname = '{PIPELINE}'")
    )


def test_score_source_publishes_the_ranked_tables(pg_hook_delphi):
    _seed_crosswalk(pg_hook_delphi)
    _seed_versioned(pg_hook_delphi)

    score_source(pg_hook_delphi, SOURCE, CROSSWALK)

    assert _tables(pg_hook_delphi) == ["flash_geo_avg", "flash_scores", "flash_signal_counts"]
    scores = get_table_data(pg_hook_delphi, f"{PIPELINE}.flash_scores", "polars").sort("rank")
    assert scores.columns == [
        "signal",
        "geo_type",
        "geo_value",
        "age_group",
        "time_value",
        "window_days",
        "value",
        "score",
        "reviewed",
        "rank",
    ]

    top = scores.row(0, named=True)
    assert (top["signal"], top["geo_value"], top["age_group"]) == ("visits::young", "s2", "young")
    assert (top["time_value"], top["value"], top["score"], top["rank"]) == (SPIKE_WEEK, 500.0, 1.0, 1)

    # The newest week is never scored, and nothing older than scoring_days is.
    assert scores["time_value"].max() < WEEKS[-1]
    assert scores["time_value"].min() >= WEEKS[-1] - dt.timedelta(days=28)
    # Every state stream gets a row (backfill); the unscored nation gets none.
    state_streams = scores.filter(pl.col("geo_type") == "state").select("signal", "geo_value").n_unique()
    assert state_streams == 12
    assert "nation" not in scores["geo_type"].to_list()
    # Closed, deleted and zero-filled rows were not read.
    assert scores.filter(pl.col("value").is_in([9999.0, 0.0])).is_empty()

    geo_avg = get_table_data(pg_hook_delphi, f"{PIPELINE}.flash_geo_avg", "polars")
    assert geo_avg.height == scores.select("geo_type", "geo_value").n_unique()
    counts = dict(get_table_data(pg_hook_delphi, f"{PIPELINE}.flash_signal_counts", "records"))
    assert sum(counts.values()) == scores.height


def test_score_source_gives_a_geo_that_spans_parents_one_group(pg_hook_delphi):
    """s1 is in h1 by population. If it were also scored in h2, the join would duplicate its rows."""
    _seed_crosswalk(pg_hook_delphi)
    _seed_versioned(pg_hook_delphi, spike_state="s1")

    score_source(pg_hook_delphi, SOURCE, CROSSWALK)

    scores = get_table_data(pg_hook_delphi, f"{PIPELINE}.flash_scores", "polars")
    assert scores.select("signal", "geo_type", "geo_value", "time_value").is_duplicated().sum() == 0
    assert scores.sort("rank").row(0, named=True)["geo_value"] == "s1"


def test_score_source_replaces_the_previous_run(pg_hook_delphi):
    _seed_crosswalk(pg_hook_delphi)
    _seed_versioned(pg_hook_delphi, spike_state="s2")
    score_source(pg_hook_delphi, SOURCE, CROSSWALK)
    # A view depends on the published table; the next run must keep the table.
    pg_hook_delphi.run(f"CREATE VIEW {PIPELINE}.top_rows AS SELECT * FROM {PIPELINE}.flash_scores WHERE rank <= 3")
    _seed_versioned(pg_hook_delphi, spike_state="s5")

    score_source(pg_hook_delphi, SOURCE, CROSSWALK)
    assert pg_hook_delphi.get_first(f"SELECT geo_value FROM {PIPELINE}.top_rows WHERE rank = 1")[0] == "s5"

    assert _tables(pg_hook_delphi) == ["flash_geo_avg", "flash_scores", "flash_signal_counts"]
    scores = get_table_data(pg_hook_delphi, f"{PIPELINE}.flash_scores", "polars").sort("rank")
    assert scores.row(0, named=True)["geo_value"] == "s5"
    assert scores.filter((pl.col("geo_value") == "s2") & (pl.col("score") == 1.0)).is_empty()


def test_score_source_skips_a_pipeline_with_no_versioned_table(pg_hook_delphi):
    score_source(pg_hook_delphi, SOURCE, CROSSWALK)
    assert _tables(pg_hook_delphi) == []


def test_score_source_scores_a_lagging_signal_and_ignores_nan_and_stopped_signals(pg_hook_delphi):
    """`late` ends 5 weeks before `visits`, more than scoring_days. It is still
    scored on its own newest weeks. NaN rows of `visits` are not values."""
    _seed_crosswalk(pg_hook_delphi)
    _seed_versioned(pg_hook_delphi)
    late_weeks = WEEKS[:-5]
    rows = []
    for index, state in enumerate(STATES):
        values = [10.0 + 0.01 * index * (ii % 2) for ii in range(len(late_weeks))]
        if state == "s6":
            values[-2] = 500.0
        rows += _stream("late", "state", state, "young", values + [None] * 5)[: len(late_weeks)]
    rows += _stream("visits", "state", "s1", "nan", [float("nan")] * len(WEEKS))
    # A signal that stopped more than history_days before the newest data.
    for state in STATES:
        rows += [
            {**row, "time_value": row["time_value"] - dt.timedelta(days=700)}
            for row in _stream("stopped", "state", state, "young", [10.0] * len(WEEKS))
        ]
    pg_hook_delphi.write_polars_df_to_postgres(
        pl.DataFrame(rows, schema_overrides={"report_ts_nominal_end": pl.Datetime}),
        f"{PIPELINE}_versioned.main",
        mode="append",
    )

    score_source(pg_hook_delphi, SOURCE, CROSSWALK)

    scores = get_table_data(pg_hook_delphi, f"{PIPELINE}.flash_scores", "polars")
    late = scores.filter(pl.col("signal") == "late::young").sort("rank")
    assert late.select("geo_value").n_unique() == 6
    assert (late.row(0, named=True)["geo_value"], late.row(0, named=True)["time_value"]) == ("s6", late_weeks[-2])
    assert scores.filter(pl.col("signal").is_in(["visits::nan", "stopped::young"])).is_empty()
    assert scores.filter(pl.col("score").is_nan()).is_empty()


def test_flash_task_skips_a_backfill_run():
    """A backfill turns `emit_versioned_asset` off. The task must skip before it opens a connection."""
    flash_scoring = make_flash_task(SOURCE)
    with pytest.raises(AirflowSkipException):
        flash_scoring.function(CROSSWALK, {"emit_versioned_asset": False})
