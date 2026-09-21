"""Ordering timestamp for run_queue, read from the key both sides already hold.

The asset side enqueues under `queue_key` and the pipeline side gates on
`raw_file_name`; both are the same S3 key (or claims' source_timestamp_key).
Every such key embeds the pull timestamp, so the queue orders by arrival
without either side threading a separate value through DAG config. This keeps
the FIFO gate independent of `report_ts_nominal`, which is the version stamp
and differs in meaning across sources (Socrata data date, GRASP load date,
sleepcycle pull time).
"""

import re

import pendulum

# S3 keys use YYYYMMDDTHHMMSS; claims' source_timestamp_key uses YYYY_MM_DDtHH_mm. Seconds optional.
_KEY_TS = re.compile(r"(\d{4})_?(\d{2})_?(\d{2})[Tt](\d{2})_?(\d{2})(?:_?(\d{2}))?")


def queue_ts_from_key(key: str) -> str:
    """Pull timestamp embedded in KEY as a naive UTC 'YYYY-MM-DD HH:MM:SS'."""
    m = _KEY_TS.search(key)
    if m is None:
        raise ValueError(f"queue key {key!r} carries no pull timestamp")
    y, mo, d, h, mi, sec = m.groups(default="00")
    return pendulum.datetime(int(y), int(mo), int(d), int(h), int(mi), int(sec), tz="UTC").to_datetime_string()
