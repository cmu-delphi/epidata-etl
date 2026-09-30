"""Utility functions used by the claims pipeline."""

import re
from dataclasses import dataclass, field

import pendulum

TIMESTAMP_TABLENAME_FORMAT = "YYYY_MM_DDTHH_mm"


@dataclass
class ClaimsFTPMetadata:
    """Parsed metadata from an Vendor FTP filename.

    Chunked files with the same source and timestamp share a
    source_timestamp_key and get merged by `merge_chunks`. The first six months
    of deliveries were chunked and later ones are not, so both cases must work.
    """

    source: str
    date: pendulum.DateTime
    filenames: list[str] = field(default_factory=list)
    chunk: int | None = None

    @property
    def source_timestamp_key(self) -> str:
        return f"{self.source}__{self.date.in_tz('UTC').format(TIMESTAMP_TABLENAME_FORMAT).lower()}"

    def merge_chunks(self, other: "ClaimsFTPMetadata"):
        """Absorb another metadata's filenames (for chunked deliveries)."""
        self.filenames.extend(other.filenames)

    def to_dict(self) -> dict:
        return {
            "filenames": self.filenames,
            "date": self.date,
            "source": self.source,
            "chunk": self.chunk,
            "source_timestamp_key": self.source_timestamp_key,
        }


def parse_claims_ftp_filename(file_obj) -> ClaimsFTPMetadata | None:
    """Turn the filename into information about the contents."""
    filename = file_obj.filename
    if filename[-6:] != "csv.gz":
        return None

    # Split into source, chunk number, and date. Examples:
    # EDI_AGG_OUTPATIENT_3_06022020_0352CDT.csv.gz
    # EDI_AGG_INPATIENT_20201125_1451CDT.csv.gz
    # 1st group: text (anything except digits 1-9)
    # 2nd group: possible chunk number (at most 3 digits)
    # 3rd group: date (8 digits, 4 digits, and a timezone)
    parsed = re.search(r"([^1-9]*)_(\d{0,3})_{0,1}(\d{8}_?\d{4}[^.]*).csv.gz$", filename)
    if parsed is None:
        raise ValueError(f"file {filename} is a csv.gz, but doesn't contain a date")
    source, chunk, file_date = parsed.groups()
    time_zone = file_date[-3:]
    # pendulum doesn't believe that CDT is a real timezone, so we have to substitute:
    if file_date[-3:] == "CDT":
        time_zone = "America/Chicago"
    # The source switched formats over time; three styles exist:
    # 1. chunked, with time in MMDDYYYY format
    # 2. unchunked, with time in MMDDYYYY format
    # 3. unchunked, with time in YYYYMMDD
    # styles 1-3 may omit the underscore separator between date and time
    has_separator = "_" in file_date[:-3]
    possible_year = int(file_date[:4])
    # MMDD as a year is always before 1231
    if possible_year > 1240:
        date_format = "YYYYMMDD_HHmm" if has_separator else "YYYYMMDDHHmm"
    else:
        date_format = "MMDDYYYY_HHmm" if has_separator else "MMDDYYYYHHmm"
    file_date = pendulum.from_format(file_date[:-3], date_format, tz=time_zone)

    source = source.lower()
    if source == "edi_agg_outpatient":
        source = "outpatient_ov"
    elif source == "edi_agg_inpatient":
        source = "inpatient_adm"
    else:
        raise ValueError(f"source is an unexpected value of {source}")

    return ClaimsFTPMetadata(
        source=source,
        date=file_date,
        filenames=[filename],
        chunk=int(chunk) if chunk else None,
    )
