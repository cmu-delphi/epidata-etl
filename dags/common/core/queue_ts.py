"""Pull timestamp read from the key both DAG sides already hold.

The asset side enqueues under `queue_key` and the pipeline side gates on
`raw_file_name`; both are the same S3 key (or claims' source_timestamp_key).
Every such key embeds the pull timestamp, so the queue orders by arrival
without either side threading a separate value through DAG config. The FIFO
gate stays independent of `report_ts_nominal`, which is a release date for most
pipelines and so ties for same-day pulls. Versioning also stores this timestamp
as `report_ts_actual` (docs/REPORT_TIME.md).
"""

import re

import pendulum

# S3 keys use YYYYMMDDTHHMMSS; claims' source_timestamp_key uses YYYY_MM_DDtHH_mm. Seconds optional.
_KEY_TS = re.compile(r"(\d{4})_?(\d{2})_?(\d{2})[Tt](\d{2})_?(\d{2})(?:_?(\d{2}))?")

# NSSP's legacy socrata files (20240418 to 20260116) carry a made-up T090000
# meant as 9am US Eastern; every other stamp is UTC.
_NSSP_EASTERN_LAST_DATE = "20260116"


def _stamp_tz(key: str, date: str, time: str) -> str:
    if key.startswith("nssp/") and "/socrata_" in key and time == "090000" and date <= _NSSP_EASTERN_LAST_DATE:
        return "America/New_York"
    return "UTC"


def queue_ts_from_key(key: str) -> str:
    """Pull timestamp embedded in KEY as a naive UTC 'YYYY-MM-DD HH:MM:SS'."""
    m = _KEY_TS.search(key)
    if m is None:
        raise ValueError(f"queue key {key!r} carries no pull timestamp")
    y, mo, d, h, mi, sec = m.groups(default="00")
    tz = _stamp_tz(key, f"{y}{mo}{d}", f"{h}{mi}{sec}")
    ts = pendulum.datetime(int(y), int(mo), int(d), int(h), int(mi), int(sec), tz=tz)
    return ts.in_timezone("UTC").to_datetime_string()


_KEY_FOLDER = re.compile(r"^[^/]+/(\d{4})(\d{2})(\d{2})/")


def nominal_ts_from_key(key: str) -> str:
    """Version time for KEY as a naive UTC 'YYYY-MM-DD HH:MM:SS'.

    The key's stamp when it falls on the folder date. A stamp dated after the
    folder is a late file for that day, so it versions at the folder day's last
    second, after the day's other pulls (docs/REPORT_TIME.md).
    """
    m = _KEY_FOLDER.search(key)
    if m is None:
        raise ValueError(f"key {key!r} has no YYYYMMDD folder")
    folder = "-".join(m.groups())
    stamp = queue_ts_from_key(key)
    if stamp[:10] == folder:
        return stamp
    if stamp[:10] > folder:
        return f"{folder} 23:59:59"
    raise ValueError(f"key {key!r} is stamped before its folder date")
