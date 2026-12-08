"""Pull step for the FluView pipeline.

Reads each geo tier's zip from S3, picks the sheet members by suffix, drops
CDC's preamble line, maps the header through ``CDC_TO_RAW_COLUMN`` and writes
each sheet's rows to its raw table. The stock ``S3ToPostgresOperator`` cannot
do this: the files are zipped, carry a preamble before the header, and the
header names are not valid Postgres identifiers. See ``README.md`` ("pull").
"""

import csv
import io
import zipfile

import structlog
from airflow.sdk.exceptions import AirflowFailException

import dags.delphi_fluview.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

logger = structlog.get_logger("fluview")


def reshape_sheet(text: str, columns: list[str]) -> list[list[str]]:
    """Lay one sheet's data rows out in ``columns`` order, padding absent columns with ''.

    Line 1 is CDC's preamble, line 2 the header. An unknown header name fails the pull.
    """
    rows = [r for r in csv.reader(io.StringIO(text)) if r]
    if len(rows) < 2:
        return []
    header = [CONST.CDC_TO_RAW_COLUMN.get(h.strip(), h.strip()) for h in rows[1]]
    unknown = sorted(set(header) - set(columns))
    if unknown:
        raise AirflowFailException(f"Unexpected columns {unknown} in CDC sheet; raw table has {columns}")
    positions = [header.index(c) if c in header else None for c in columns]
    return [[row[i] if i is not None and i < len(row) else "" for i in positions] for row in rows[2:]]


def sheet_for_member(name: str) -> str | None:
    """Map a zip member name to its sheet, or None for members we do not load."""
    return next((sheet for suffix, sheet in CONST.SHEET_MEMBER_SUFFIXES.items() if name.endswith(suffix)), None)


def read_zip_sheets(zip_bytes: bytes) -> dict[str, str]:
    """Return the decoded text of every recognised sheet in one geo tier's zip."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        return {sheet_for_member(n): zf.read(n).decode("utf-8") for n in zf.namelist() if sheet_for_member(n)}


def _write_raw_table(
    pg_hook: PostgresHookDelphi, postgres_table_name: str, columns: list[str], rows: list[list[str]]
) -> int:
    """Write one sheet's already-reshaped rows into a raw all-TEXT staging table."""
    out_buf = io.StringIO()
    writer = csv.writer(out_buf)
    writer.writerow(columns)
    writer.writerows(rows)
    out_buf.seek(0)
    # All-TEXT columns; normalize_table.sql casts and turns 'X'/'' into NULL.
    pg_hook.write_csv_text_to_postgres(
        out_buf,
        postgres_table_name,
        schema_types=None,
        mode="drop-create",
    )
    logger.info("loaded fluview sheet to pg", table=postgres_table_name, rows=len(rows))
    return len(rows)


def load_sheets_to_pg(
    s3_keys: list[str],
    raw_tables: dict[str, str],
    s3_bucket: str,
    aws_conn_id: str,
    postgres_conn_id: str,
) -> dict[str, int]:
    """Unzip every geo tier's zip and load each sheet's rows into its raw table.

    ``s3_keys`` is one zip key per geo tier. A zip lacking a sheet's member
    contributes nothing to that sheet, so the raw table may be header-only.
    Returns the number of data rows written per sheet.
    """
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    pg_hook = PostgresHookDelphi(postgres_conn_id=postgres_conn_id)

    sheet_texts: dict[str, list[str]] = {sheet: [] for sheet in CONST.SHEETS}
    for key in s3_keys:
        zip_bytes = s3_hook.get_key(key=key, bucket_name=s3_bucket).get()["Body"].read()
        for sheet, text in read_zip_sheets(zip_bytes).items():
            sheet_texts[sheet].append(text)

    counts = {}
    for sheet, spec in CONST.SHEETS.items():
        rows = []
        for text in sheet_texts[sheet]:
            data_rows = reshape_sheet(text, spec["columns"])
            logger.info("read fluview sheet", sheet=sheet, data_rows=len(data_rows))
            rows.extend(data_rows)
        counts[sheet] = _write_raw_table(pg_hook, raw_tables[sheet], spec["columns"], rows)
    return counts
