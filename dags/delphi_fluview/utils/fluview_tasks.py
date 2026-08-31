"""Pull helper for the FluView pipeline.

Why this isn't ``S3ToPostgresOperator`` (like nrevss): the FluView S3 CSVs are
not COPY-ready. Two problems the standard operator can't handle:

1. Each sheet keeps CDC's 1-line human preamble *before* the real header row
   (RESEARCH §7), so the operator would read the preamble as the header.
2. The CDC header names have spaces / ``%`` / parentheses (e.g. ``AGE 0-4``,
   ``A (2009 H1N1)``) which are not valid Postgres identifiers.

This helper streams each tier's ``.csv.gz`` from S3, drops the preamble, replaces
the header with the safe snake_case column names, concatenates the tiers, and
COPYs the result into one raw all-TEXT staging table via the shared hook.
"""

import gzip
import io

import structlog

from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

logger = structlog.get_logger("fluview")


def _read_gz_key(s3_hook, bucket: str, key: str) -> str:
    """Download an S3 ``.csv.gz`` object and return its decoded text."""
    obj = s3_hook.get_key(key=key, bucket_name=bucket)
    raw = obj.get()["Body"].read()
    return gzip.decompress(raw).decode("utf-8")


def load_sheet_to_pg(
    s3_keys: list[str],
    columns: list[str],
    postgres_table_name: str,
    s3_bucket: str,
    aws_conn_id: str,
    postgres_conn_id: str,
) -> int:
    """Load one FluView sheet (across tiers) into a raw Postgres staging table.

    Every key in ``s3_keys`` must share the same column layout as ``columns``
    (that's why the public state tier, which is seasonal, is loaded via a
    separate call). Returns the number of data rows written.

    Each source file is ``preamble line`` + ``header line`` + data rows; we keep
    the data rows only and prepend a single safe header built from ``columns``.
    """
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    s3_hook = S3Hook(aws_conn_id=aws_conn_id)

    out_lines = [",".join(columns)]
    for key in s3_keys:
        text = _read_gz_key(s3_hook, s3_bucket, key)
        # splitlines() drops the trailing newline; rows[0] = preamble,
        # rows[1] = CDC header, rows[2:] = data. Pass data rows through verbatim
        # so original quoting/escaping is preserved for COPY to parse.
        rows = text.splitlines()
        data_rows = rows[2:]
        logger.info("read fluview sheet", key=key, data_rows=len(data_rows))
        out_lines.extend(data_rows)

    n_data = len(out_lines) - 1
    combined = "\n".join(out_lines) + "\n"

    pg_hook = PostgresHookDelphi(postgres_conn_id=postgres_conn_id)
    # schema_types=None -> table is created with all-TEXT columns; normalize SQL
    # does the typed casting (with 'X'/'' -> NULL).
    pg_hook.write_csv_text_to_postgres(
        io.StringIO(combined),
        postgres_table_name,
        schema_types=None,
        mode="drop-create",
    )
    logger.info("loaded fluview sheet to pg", table=postgres_table_name, rows=n_data)
    return n_data
