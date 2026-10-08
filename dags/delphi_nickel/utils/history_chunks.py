"""Date bounds for one nickel run, and the chunk plan for a history load.

A history load replays the full history of one pull as several pipeline runs,
one per date chunk, all versioned under the source date of that pull.
See docs/README.md § History load.
"""

from datetime import date, datetime, timedelta

import dags.delphi_nickel.utils.constants as CONST


def _parse(yyyymmdd: str) -> date:
    return datetime.strptime(yyyymmdd, "%Y%m%d").date()


def _format(day: date) -> str:
    return day.strftime("%Y%m%d")


def run_key(filename: str, chunk_start: str | None, chunk_end: str | None) -> str:
    """Return the run_queue key and pipeline_runs raw_file_name. Chunks of one pull need different keys."""
    return filename if chunk_start is None else f"{filename}#{chunk_start}-{chunk_end}"


def table_suffix(source_date: str, chunk_start: str | None) -> str:
    return source_date if chunk_start is None else f"{source_date}_{chunk_start}"


def normalize_date_bounds(source_date: str, time_window_days: int, chunk_end: str | None) -> tuple[str, str]:
    """Return the first and last reference_date (ISO) that normalize keeps."""
    source = _parse(source_date)
    if time_window_days >= 0:
        date_from = source - timedelta(days=time_window_days)
    else:
        date_from = date.fromisoformat(CONST.REFERENCE_DATE_CUTOFF)
    # Never past the source date: later reference_dates are junk.
    date_to = min(_parse(chunk_end) + timedelta(days=CONST.CHUNK_PAD_DAYS), source) if chunk_end else source
    return date_from.isoformat(), date_to.isoformat()


def plan_history_chunks(file_dict: dict, history_start: date, chunk_days: int) -> list[dict]:
    """Split one pull into date chunks, newest first.

    Each chunk's time_window_days reaches back to its start minus
    CHUNK_PAD_DAYS. The pipeline cuts smoothed rows outside the chunk, so
    chunks publish disjoint days. Newest first, because the versioning ledger check
    fails if the first ingest into an empty table writes no rows, and the oldest
    chunks are almost empty.
    """
    source = _parse(file_dict["source_date"])
    chunks = []
    chunk_end = source
    while chunk_end >= history_start:
        chunk_start = max(history_start, chunk_end - timedelta(days=chunk_days - 1))
        chunks.append(
            {
                **file_dict,
                "chunk_start": _format(chunk_start),
                "chunk_end": _format(chunk_end),
                "time_window_days": (source - chunk_start).days + CONST.CHUNK_PAD_DAYS,
            }
        )
        chunk_end = chunk_start - timedelta(days=1)
    return chunks
