from datetime import date, timedelta

import dags.delphi_nickel.utils.constants as CONST
from dags.delphi_nickel.utils.history_chunks import (
    normalize_date_bounds,
    plan_history_chunks,
    run_key,
    table_suffix,
)

PULL = {"filename": "nickel/20261002/pull_data_20261002T141100.parquet", "source_date": "20261002"}


def _day(yyyymmdd: str) -> date:
    return date(int(yyyymmdd[:4]), int(yyyymmdd[4:6]), int(yyyymmdd[6:]))


def test_regular_run_keeps_filename_and_source_date():
    assert run_key(PULL["filename"], None, None) == PULL["filename"]
    assert table_suffix("20261002", None) == "20261002"


def test_chunks_get_distinct_keys_and_suffixes():
    assert run_key("f.parquet", "20160101", "20160628") == "f.parquet#20160101-20160628"
    assert table_suffix("20261002", "20160101") == "20261002_20160101"


def test_bounds_for_window_full_history_and_chunk():
    assert normalize_date_bounds("20261002", 96, None) == ("2026-06-28", "2026-10-02")
    assert normalize_date_bounds("20261002", -1, None) == (CONST.REFERENCE_DATE_CUTOFF, "2026-10-02")
    assert normalize_date_bounds("20261002", 3933, "20160628") == ("2015-12-26", "2016-07-26")
    # The newest chunk's pad stops at the pull: later dates are junk.
    assert normalize_date_bounds("20261002", 120, "20261002") == ("2026-06-04", "2026-10-02")


def test_chunks_tile_history_newest_first_without_gaps_or_overlap():
    chunks = plan_history_chunks(PULL, date(2010, 1, 1), 180)
    assert chunks[0]["chunk_end"] == "20261002"
    assert chunks[-1]["chunk_start"] == "20100101"
    for newer, older in zip(chunks, chunks[1:]):
        assert _day(older["chunk_end"]) == _day(newer["chunk_start"]) - timedelta(days=1)
    assert all((_day(c["chunk_end"]) - _day(c["chunk_start"])).days < 180 for c in chunks)


def test_chunk_window_reaches_back_to_its_warmup():
    for chunk in plan_history_chunks(PULL, date(2025, 1, 1), 100):
        date_from, date_to = normalize_date_bounds(PULL["source_date"], chunk["time_window_days"], chunk["chunk_end"])
        assert date.fromisoformat(date_from) == _day(chunk["chunk_start"]) - timedelta(days=CONST.CHUNK_PAD_DAYS)
        pad_end = min(_day(chunk["chunk_end"]) + timedelta(days=CONST.CHUNK_PAD_DAYS), _day(PULL["source_date"]))
        assert date_to == pad_end.isoformat()


def test_chunks_carry_the_pull():
    chunks = plan_history_chunks(PULL, date(2026, 1, 1), 365)
    assert len(chunks) == 1
    assert chunks[0]["filename"] == PULL["filename"]
    assert chunks[0]["source_date"] == PULL["source_date"]


def test_history_start_after_pull_plans_nothing():
    assert plan_history_chunks(PULL, date(2027, 1, 1), 180) == []
