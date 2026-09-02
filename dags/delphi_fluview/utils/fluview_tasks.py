"""Pull helper for the FluView pipeline.

Why this isn't ``S3ToPostgresOperator`` (like nrevss): the FluView data isn't
COPY-ready. Three problems the standard operator can't handle:

1. S3 holds CDC's zip verbatim, one per geo tier, so the sheets have to be
   unzipped first.
2. Each sheet keeps CDC's 1-line human preamble *before* the real header row,
   so the operator would read the preamble as the header.
3. The CDC header names have spaces / ``%`` / parentheses (e.g. ``AGE 0-4``,
   ``A (2009 H1N1)``) which are not valid Postgres identifiers.

This helper downloads each geo tier's zip from S3 once, picks out the sheet
members by suffix (CDC renamed ``WHO_NREVSS_*`` to ``ICL_NREVSS_*`` in 2026),
drops the preamble, reads the real CDC header off line 2 and maps each name
through ``constants.CDC_TO_RAW_COLUMN`` to lay the data rows out in the raw
table's column order (an unmapped CDC name fails loudly; a column the file
doesn't carry loads as empty, i.e. NULL after normalize). A zip lacking a
sheet's member (e.g. an old issue with no lab data) contributes nothing to
that sheet, so old issues still produce a header-only raw table for it.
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
    """Lay one CDC sheet's data rows out in ``columns`` order, padding absent columns with ''."""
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


def _write_raw_table(pg_hook: PostgresHookDelphi, postgres_table_name: str, columns: list[str], rows: list[list[str]]) -> int:
    """Write one sheet's already-reshaped rows into a raw all-TEXT staging table."""
    out_buf = io.StringIO()
    writer = csv.writer(out_buf)
    writer.writerow(columns)
    writer.writerows(rows)
    out_buf.seek(0)
    # schema_types=None -> table is created with all-TEXT columns; normalize SQL
    # does the typed casting (with 'X'/'' -> NULL).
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

    ``s3_keys`` is one zip key per geo tier. Each zip is read from S3 once and
    its recognised sheet members are reshaped into their raw table's column
    order; a zip lacking a sheet's member contributes nothing to that sheet.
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
