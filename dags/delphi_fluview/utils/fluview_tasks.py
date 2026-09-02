"""Pull helper for the FluView pipeline.

Why this isn't ``S3ToPostgresOperator`` (like nrevss): the FluView S3 CSVs are
not COPY-ready. Two problems the standard operator can't handle:

1. Each sheet keeps CDC's 1-line human preamble *before* the real header row
   , so the operator would read the preamble as the header.
2. The CDC header names have spaces / ``%`` / parentheses (e.g. ``AGE 0-4``,
   ``A (2009 H1N1)``) which are not valid Postgres identifiers.

This helper streams each geo tier's ``.csv.gz`` from S3, drops the preamble, reads
the real CDC header off line 2 and maps each name through
``constants.CDC_TO_RAW_COLUMN`` to lay the data rows out in the raw table's
column order (an unmapped CDC name fails loudly; a column the file doesn't
carry loads as empty, i.e. NULL after normalize), concatenates the geo tiers, and
COPYs the result into one raw all-TEXT staging table via the shared hook.
"""

import csv
import gzip
import io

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


def _read_gz_key(s3_hook, bucket: str, key: str) -> str:
    """Download an S3 ``.csv.gz`` object and return its decoded text."""
    obj = s3_hook.get_key(key=key, bucket_name=bucket)
    raw = obj.get()["Body"].read()
    return gzip.decompress(raw).decode("utf-8")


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
    sheet_keys: dict[str, list[str]],
    raw_tables: dict[str, str],
    s3_bucket: str,
    aws_conn_id: str,
    postgres_conn_id: str,
) -> dict[str, int]:
    """Load every sheet's geo-tier files into its raw table. Returns data rows per sheet.

    Every key's CDC header is read independently and mapped onto its sheet's
    columns (the seasonal state geo tier and the weekly nat/hhs/cen geo tiers
    are still loaded via separate keys, since they land in different raw
    tables). An empty key list still produces a header-only table.

    Each source file is ``preamble line`` + ``CDC header line`` + data rows;
    ``reshape_sheet`` drops the preamble and lays the data rows out in the
    raw table's column order.
    """
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    pg_hook = PostgresHookDelphi(postgres_conn_id=postgres_conn_id)
    counts = {}
    for sheet, spec in CONST.SHEETS.items():
        rows = []
        for key in sheet_keys[sheet]:
            text = _read_gz_key(s3_hook, s3_bucket, key)
            data_rows = reshape_sheet(text, spec["columns"])
            logger.info("read fluview sheet", key=key, sheet=sheet, data_rows=len(data_rows))
            rows.extend(data_rows)
        counts[sheet] = _write_raw_table(pg_hook, raw_tables[sheet], spec["columns"], rows)
    return counts
