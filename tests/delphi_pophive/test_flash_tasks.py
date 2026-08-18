"""Real-postgres wiring test for pophive's flash task (flash_tasks.py).

The algorithm itself (leave-window-out diffs, cross-sectional scoring,
rank/threshold/backfill/canary logic) is exhaustively unit-tested against
pure polars frames in tests/common/test_flash.py -- nothing here re-verifies
that math. This is a smoke test for the *wiring*: that
`flash_score_pophive_table` reads from the right tables/columns
(`pophive_versioned.main_latest`, the geomap crosswalk's `_pairs`/`_geo_pop`
tables), that the flash.py SQL builders' output round-trips correctly
through a raw cursor, and that the three output tables land with the
expected schema.
"""

import datetime as dt

import polars as pl
import pytest

from dags.delphi_pophive.utils.flash_tasks import flash_score_pophive_table
from tests.conftest import get_callable_from_task, get_table_data

VERSIONED_TABLE = "pophive_versioned.main_latest"
VERSIONED_STAGING_TABLE = "pophive_versioned.main_latest_staging"
CROSSWALK_BASE = "geomap.crosswalk_flash_test"
FLASH_SCORES = "pophive.flash_scores"
FLASH_GEO_AVG = "pophive.flash_geo_avg"
FLASH_SIGNAL_COUNTS = "pophive.flash_signal_counts"

_TASK_FN = get_callable_from_task(flash_score_pophive_table)


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.run(
        "CREATE SCHEMA IF NOT EXISTS pophive; "
        "CREATE SCHEMA IF NOT EXISTS pophive_versioned; "
        "CREATE SCHEMA IF NOT EXISTS geomap;"
    )
    yield
    pg_hook_delphi.run(f"""
        DROP MATERIALIZED VIEW IF EXISTS {VERSIONED_TABLE};
        DROP TABLE IF EXISTS {VERSIONED_STAGING_TABLE};
        DROP TABLE IF EXISTS {CROSSWALK_BASE}_pairs;
        DROP TABLE IF EXISTS {CROSSWALK_BASE}_geo_pop;
        DROP TABLE IF EXISTS {FLASH_SCORES};
        DROP TABLE IF EXISTS {FLASH_GEO_AVG};
        DROP TABLE IF EXISTS {FLASH_SIGNAL_COUNTS};
    """)


def _seed_crosswalk(pg_hook):
    """2 states per HHS region, 2 HHS regions under one nation -- enough for
    score_against_groups to have a real (non-degenerate) cross-section at the
    state level. `us` deliberately gets no geo_pop row, exercising the
    missing-population fallback."""
    pairs = pl.DataFrame(
        {
            "from_type": ["state"] * 4 + ["hhs"] * 2,
            "from_val": ["geo1", "geo2", "geo3", "geo4", "hhs1", "hhs2"],
            "to_type": ["hhs"] * 4 + ["nation"] * 2,
            "to_val": ["hhs1", "hhs1", "hhs2", "hhs2", "us", "us"],
            "pop": [1000] * 6,
        }
    )
    pg_hook.write_polars_df_to_postgres(
        pairs,
        f"{CROSSWALK_BASE}_pairs",
        schema_types={
            "from_type": "text",
            "from_val": "text",
            "to_type": "text",
            "to_val": "text",
            "pop": "bigint",
        },
        mode="drop-create",
    )
    geo_pop = pl.DataFrame(
        {"geo_type": ["state"] * 4, "geo_val": ["geo1", "geo2", "geo3", "geo4"], "pop": [1000] * 4}
    )
    pg_hook.write_polars_df_to_postgres(
        geo_pop,
        f"{CROSSWALK_BASE}_geo_pop",
        schema_types={"geo_type": "text", "geo_val": "text", "pop": "bigint"},
        mode="drop-create",
    )


def _seed_versioned_table(pg_hook):
    """20 days of daily data for 4 states (2 age groups each) + one nation
    row; `geo2`/age_group "young" spikes 5 days before the run date. 20 days
    (> the largest default window, 14) so a window=14 leave-window-out mean
    has at least one valid position.

    `main_latest` is a real materialized view here, not a plain table --
    `flash_score_pophive_table` issues `REFRESH MATERIALIZED VIEW` against it
    (see flash_tasks.py's comment on the versioning_tasks["after"] race), and
    that statement errors outright against a plain table. Load rows into a
    staging table, then define the matview over it, so the refresh is a
    real (if no-op) refresh rather than untested.
    """
    today = dt.date.today()
    dates = [today - dt.timedelta(days=d) for d in range(19, -1, -1)]
    rows = []
    for age_group in ("young", "old"):
        for i, d in enumerate(dates):
            for geo in ("geo1", "geo2", "geo3", "geo4"):
                value = 10.0 + (i % 3)
                if geo == "geo2" and age_group == "young" and i == len(dates) - 5:
                    value = 500.0
                rows.append(
                    {
                        "signal": "sig1",
                        "geo_type": "state",
                        "geo_value": geo,
                        "age_group": age_group,
                        "fill_method": "source",
                        "time_value": d,
                        "value": value,
                    }
                )
    for i, d in enumerate(dates):
        rows.append(
            {
                "signal": "sig1",
                "geo_type": "nation",
                "geo_value": "us",
                "age_group": "all",
                "fill_method": "source",
                "time_value": d,
                "value": 40.0 + (i % 3),
            }
        )
    df = pl.DataFrame(rows)
    pg_hook.write_polars_df_to_postgres(
        df,
        VERSIONED_STAGING_TABLE,
        schema_types={
            "signal": "text",
            "geo_type": "text",
            "geo_value": "text",
            "age_group": "text",
            "fill_method": "text",
            "time_value": "date",
            "value": "double precision",
        },
        mode="drop-create",
    )
    pg_hook.run(f"""
        DROP MATERIALIZED VIEW IF EXISTS {VERSIONED_TABLE};
        CREATE MATERIALIZED VIEW {VERSIONED_TABLE} AS SELECT * FROM {VERSIONED_STAGING_TABLE};
    """)


def test_flash_score_pophive_table_writes_all_three_tables(pg_hook_delphi):
    _seed_crosswalk(pg_hook_delphi)
    _seed_versioned_table(pg_hook_delphi)

    _TASK_FN(crosswalk_table_name=CROSSWALK_BASE)

    scores = get_table_data(pg_hook_delphi, FLASH_SCORES, "polars")
    geo_avg = get_table_data(pg_hook_delphi, FLASH_GEO_AVG, "polars")
    signal_counts = get_table_data(pg_hook_delphi, FLASH_SIGNAL_COUNTS, "polars")

    assert not scores.is_empty()
    assert {"signal", "geo_type", "geo_value", "age_group", "time_value", "window_days", "value", "score", "rank"} <= set(
        scores.columns
    )
    # the spiking (signal, age_group) stream should be present and ranked.
    spiking = scores.filter((pl.col("geo_value") == "geo2") & (pl.col("age_group") == "young"))
    assert not spiking.is_empty()
    assert spiking["rank"].min() is not None

    # composite signal identity: age_group folded into `signal`, original
    # age_group column still present as passthrough metadata.
    assert all("::" in s for s in scores["signal"].unique().to_list())

    # nation has no parent in FLASH_SIBLING_PARENTS, so it gets no sibling
    # group and is excluded from scoring entirely.
    assert scores.filter(pl.col("geo_type") == "nation").is_empty()

    assert not geo_avg.is_empty()
    assert set(geo_avg.columns) == {"geo_type", "geo_value", "average_score"}

    assert not signal_counts.is_empty()
    assert set(signal_counts.columns) == {"signal", "count"}


def test_flash_score_pophive_table_carries_forward_untouched_signals(pg_hook_delphi):
    """A signal present in a previous run's flash_scores but absent from this
    run's source data should survive in the rebuilt table."""
    _seed_crosswalk(pg_hook_delphi)
    _seed_versioned_table(pg_hook_delphi)

    stale_row = pl.DataFrame(
        {
            "signal": ["old_signal::young"],
            "geo_type": ["state"],
            "geo_value": ["geo9"],
            "age_group": ["young"],
            "time_value": [dt.date.today() - dt.timedelta(days=30)],
            "window_days": [1],
            "value": [1.0],
            "score": [0.2],
            "reviewed": [1],
            "rank": [1],
        }
    )
    pg_hook_delphi.write_polars_df_to_postgres(
        stale_row,
        FLASH_SCORES,
        schema_types={
            "signal": "text",
            "geo_type": "text",
            "geo_value": "text",
            "age_group": "text",
            "time_value": "date",
            "window_days": "int",
            "value": "double precision",
            "score": "double precision",
            "reviewed": "int",
            "rank": "int",
        },
        mode="drop-create",
    )

    _TASK_FN(crosswalk_table_name=CROSSWALK_BASE)

    scores = get_table_data(pg_hook_delphi, FLASH_SCORES, "polars")
    carried = scores.filter(pl.col("signal") == "old_signal::young")
    assert carried.height == 1
    assert carried["reviewed"].item() == 1
