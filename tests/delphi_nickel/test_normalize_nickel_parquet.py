"""Real-postgres tests for nickel's DuckDB normalize step.

Exercises include/sql/nickel/normalize_nickel_parquet.sql as the DAG
runs it: a select_sql over the raw parquet, streamed into Postgres by
PostgresHookDelphi.write_parquet_file_to_postgres. Checks each rule the old
Postgres-side normalize applied: key/encountertype/date filters, zip padding,
the "<1" + "1-4" -> "0-4" merge, the "All" stratum (unknown age included, then
dropped as its own stratum), and the encountertype pivot.
"""

from datetime import date, timedelta

import jinja2
import polars as pl
import pytest

import dags.delphi_nickel.utils.constants as CONST
from dags.delphi_nickel.utils.history_chunks import normalize_date_bounds
from tests.conftest import CONSTS, get_table_data_query

SQL = CONSTS.SQL_ROOT / "nickel" / "normalize_nickel_parquet.sql"
TABLE = f"test_schema.nickel_normalized__{CONSTS.DEFAULT_DS_NODASH}"
SOURCE_DATE = "20260801"
DAY = date(2026, 7, 1)
SIGNAL_COLUMNS = list(CONST.VALUE_COLUMNS)


def _raw_row(state="PA", zip_code="15213", age_group="18-49", encountertype="delphi_ED", day=DAY, count=1):
    return {
        "state": state,
        "zip": zip_code,
        "age_group": age_group,
        "encountertype": encountertype,
        "reference_date": day,
        **{col: count for col in SIGNAL_COLUMNS},
    }


@pytest.fixture
def normalize(pg_hook_delphi, tmp_path):
    """Write raw rows to a parquet, normalize it into Postgres, return the table as polars."""

    def _normalize(rows: list[dict], time_window_days: int = -1, chunk_end: str | None = None) -> pl.DataFrame:
        parquet_path = tmp_path / "raw.parquet"
        pl.DataFrame(
            rows,
            schema={
                "state": pl.String,
                "zip": pl.String,
                "age_group": pl.String,
                "encountertype": pl.String,
                "reference_date": pl.Date,
                **{col: pl.Int64 for col in SIGNAL_COLUMNS},
            },
        ).write_parquet(parquet_path)
        select_sql = jinja2.Template(SQL.read_text()).render(
            params={
                **dict(
                    zip(("date_from", "date_to"), normalize_date_bounds(SOURCE_DATE, time_window_days, chunk_end))
                ),
                "global_min_date": CONST.GLOBAL_REFERENCE_DATE_CUTOFF,
                "geo_cols": list(CONST.RAW_LOCATION_COLUMNS) + ["age_group"],
                "encountertypes_to_keep": tuple(CONST.ENCOUNTERTYPES_MAP),
                "encountertype_map": list(CONST.ENCOUNTERTYPES_MAP.items()),
                "encountertype_groups": list(set(CONST.ENCOUNTERTYPES_MAP.values())),
                "signal_columns": SIGNAL_COLUMNS,
            }
        )
        pg_hook_delphi.write_parquet_file_to_postgres(
            parquet_filepath=str(parquet_path),
            postgres_table_name=TABLE,
            schema_types=CONST.NORMALIZED_COLUMNS,
            mode="drop-create",
            select_sql=select_sql,
        )
        return get_table_data_query(
            pg_hook_delphi, f"SELECT * FROM {TABLE} ORDER BY state, zip, age_group, time_value", "polars"
        )

    return _normalize


def _row(result: pl.DataFrame, **keys) -> dict:
    matched = result.filter(*(pl.col(key) == value for key, value in keys.items()))
    assert matched.height == 1, f"expected one row for {keys}, got {matched.height}"
    return matched.row(0, named=True)


def test_output_columns_match_normalized_schema(normalize):
    result = normalize([_raw_row()])
    assert result.columns == list(CONST.NORMALIZED_COLUMNS)


def test_pivots_encountertypes_into_signal_columns(normalize):
    result = normalize([_raw_row(encountertype="delphi_ED", count=3), _raw_row(encountertype="delphi_IP", count=5)])
    row = _row(result, age_group="18-49")
    assert row["flu1_ed"] == 3
    assert row["flu1_ip"] == 5
    assert row["total_encounters_ip"] == 5
    # No delphi_OP row for this key, so its columns stay NULL (not 0).
    assert row["flu1_op"] is None


def test_drops_unused_encountertypes(normalize):
    result = normalize(
        [_raw_row(count=2), _raw_row(encountertype="ED", count=100), _raw_row(encountertype=None, count=100)]
    )
    assert _row(result, age_group="18-49")["flu1_ed"] == 2


def test_merges_youngest_age_groups(normalize):
    result = normalize([_raw_row(age_group="<1", count=2), _raw_row(age_group="1-4", count=3)])
    assert set(result["age_group"]) == {"0-4", "All"}
    assert _row(result, age_group="0-4")["covid_ed"] == 5


def test_all_stratum_includes_unknown_age_and_unknown_is_dropped(normalize):
    result = normalize(
        [
            _raw_row(age_group="18-49", count=2),
            _raw_row(age_group="65+", count=3),
            _raw_row(age_group=None, count=7),
        ]
    )
    assert set(result["age_group"]) == {"18-49", "65+", "All"}
    assert _row(result, age_group="All")["rsv_ed"] == 12


def test_filters_dates(normalize):
    result = normalize(
        [
            _raw_row(count=1),
            _raw_row(day=date(2026, 8, 2), count=100),
            _raw_row(day=date(2024, 12, 31), count=100),
            _raw_row(day=date(1840, 12, 31), count=100),
        ]
    )
    assert result["time_value"].unique().to_list() == [DAY]


def test_time_window_keeps_window_days_back_from_source_date(normalize):
    source = date(2026, 8, 1)
    window_start = source - timedelta(days=CONST.TIME_WINDOW_DAYS)
    result = normalize(
        [
            _raw_row(day=source),
            _raw_row(day=window_start),
            _raw_row(day=window_start - timedelta(days=1), count=100),
        ],
        time_window_days=CONST.TIME_WINDOW_DAYS,
    )
    assert sorted(result["time_value"].unique().to_list()) == [window_start, source]


def test_negative_time_window_keeps_history_back_to_cutoff(normalize):
    cutoff = date.fromisoformat(CONST.REFERENCE_DATE_CUTOFF)
    result = normalize([_raw_row(day=cutoff), _raw_row(day=DAY)], time_window_days=-1)
    assert sorted(result["time_value"].unique().to_list()) == [cutoff, DAY]


def test_history_chunk_keeps_only_its_span(normalize):
    chunk_start, chunk_end = date(2016, 3, 1), date(2016, 8, 27)
    window = (date(2026, 8, 1) - chunk_start).days + CONST.CHUNK_PAD_DAYS
    warmup_start = chunk_start - timedelta(days=CONST.CHUNK_PAD_DAYS)
    result = normalize(
        [
            _raw_row(day=warmup_start),
            _raw_row(day=chunk_end),
            _raw_row(day=warmup_start - timedelta(days=1), count=100),
            _raw_row(day=chunk_end + timedelta(days=CONST.CHUNK_PAD_DAYS)),
            _raw_row(day=chunk_end + timedelta(days=CONST.CHUNK_PAD_DAYS + 1), count=100),
        ],
        time_window_days=window,
        chunk_end="20160827",
    )
    pad_end = chunk_end + timedelta(days=CONST.CHUNK_PAD_DAYS)
    assert sorted(result["time_value"].unique().to_list()) == [warmup_start, chunk_end, pad_end]


def test_history_chunk_still_drops_junk_dates_before_2015(normalize):
    result = normalize([_raw_row(day=date(2014, 12, 31)), _raw_row(day=date(2015, 1, 1))], time_window_days=7000)
    assert result["time_value"].unique().to_list() == [date(2015, 1, 1)]


def test_drops_rows_with_every_key_null(normalize):
    result = normalize([_raw_row(count=1), _raw_row(state=None, zip_code=None, age_group=None, count=100)])
    # The all-NULL-key row would otherwise feed a (NULL, NULL, "All") row.
    assert result.filter(pl.col("state").is_null()).height == 0


def test_left_pads_short_zips(normalize):
    result = normalize([_raw_row(zip_code="501"), _raw_row(zip_code="2139"), _raw_row(zip_code="15213")])
    assert set(result["zip"]) == {"00501", "02139", "15213"}
