"""Real-postgres wiring test for nssp's flash task (flash_tasks.py).

The algorithm itself is unit-tested in tests/common/test_flash.py; this is a
smoke test that `flash_score_nssp_table` reads the right tables/columns and
the three output tables land with the expected schema. Mirrors
tests/delphi_pophive/test_flash_tasks.py, minus age_group.
"""

import datetime as dt

import polars as pl
import pytest

from dags.delphi_nssp.utils.flash_tasks import flash_score_nssp_table
from tests.conftest import get_callable_from_task, get_table_data

VERSIONED_TABLE = "nssp_versioned.main_latest"
VERSIONED_STAGING_TABLE = "nssp_versioned.main_latest_staging"
CROSSWALK_BASE = "geomap.crosswalk_flash_test"
FLASH_SCORES = "nssp.flash_scores"
FLASH_GEO_AVG = "nssp.flash_geo_avg"
FLASH_SIGNAL_COUNTS = "nssp.flash_signal_counts"

_TASK_FN = get_callable_from_task(flash_score_nssp_table)


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.run(
        "CREATE SCHEMA IF NOT EXISTS nssp; CREATE SCHEMA IF NOT EXISTS nssp_versioned; CREATE SCHEMA IF NOT EXISTS geomap;"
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
    """2 states per HHS region, 2 HHS regions under one nation."""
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
    """20 days for 4 states + one nation row; geo2 spikes 5 days before the
    run date. `main_latest` is a real matview, since flash_tasks.py issues
    REFRESH MATERIALIZED VIEW against it."""
    today = dt.date.today()
    dates = [today - dt.timedelta(days=d) for d in range(19, -1, -1)]
    rows = []
    for i, d in enumerate(dates):
        for geo in ("geo1", "geo2", "geo3", "geo4"):
            value = 10.0 + (i % 3)
            if geo == "geo2" and i == len(dates) - 5:
                value = 500.0
            rows.append(
                {
                    "signal": "sig1",
                    "geo_type": "state",
                    "geo_value": geo,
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


def test_flash_score_nssp_table_writes_all_three_tables(pg_hook_delphi):
    _seed_crosswalk(pg_hook_delphi)
    _seed_versioned_table(pg_hook_delphi)

    _TASK_FN(crosswalk_table_name=CROSSWALK_BASE)

    scores = get_table_data(pg_hook_delphi, FLASH_SCORES, "polars")
    geo_avg = get_table_data(pg_hook_delphi, FLASH_GEO_AVG, "polars")
    signal_counts = get_table_data(pg_hook_delphi, FLASH_SIGNAL_COUNTS, "polars")

    assert not scores.is_empty()
    assert {"signal", "geo_type", "geo_value", "time_value", "window_days", "value", "score", "rank"} <= set(
        scores.columns
    )
    spiking = scores.filter(pl.col("geo_value") == "geo2")
    assert not spiking.is_empty()
    assert spiking["rank"].min() is not None

    assert scores.filter(pl.col("geo_type") == "nation").is_empty()  # no parent -> excluded from scoring

    assert not geo_avg.is_empty()
    assert set(geo_avg.columns) == {"geo_type", "geo_value", "average_score"}

    assert not signal_counts.is_empty()
    assert set(signal_counts.columns) == {"signal", "count"}


def test_flash_score_nssp_table_carries_forward_untouched_signals(pg_hook_delphi):
    _seed_crosswalk(pg_hook_delphi)
    _seed_versioned_table(pg_hook_delphi)

    stale_row = pl.DataFrame(
        {
            "signal": ["old_signal"],
            "geo_type": ["state"],
            "geo_value": ["geo9"],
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
    carried = scores.filter(pl.col("signal") == "old_signal")
    assert carried.height == 1
    assert carried["reviewed"].item() == 1
