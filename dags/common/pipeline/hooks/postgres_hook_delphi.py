"""Delphi Postgres Hook."""

# This ensures lazy type annotations.
from __future__ import annotations

import gzip
import tempfile
from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import structlog
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.helpers import render_template
from jinja2 import Template

# These only exist for type checkers, allowing us to save memory at runtime.
if TYPE_CHECKING:
    from io import TextIOWrapper

    import polars as pl


class PostgresHookDelphi(PostgresHook):
    """Delphi Postgres Hook.

    Collects common Postgres operations for Delphi in a single class.

    Operations:
    - writing dataframes to Postgres (polars)
    - efficiently uploading S3 files to Postgres
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.logger = structlog.get_logger("postgres_hook_delphi")

    def _libpq_dsn(self) -> str:
        from psycopg2.extensions import make_dsn

        conn = self.get_connection(self.get_conn_id())
        return make_dsn(
            host=conn.host,
            port=conn.port or 5432,
            dbname=self.database or conn.schema,
            user=conn.login,
            password=conn.password,
        )

    def get_polars_df(self, sql: str, parameters=None) -> pl.DataFrame:
        """Read a query result into polars as Arrow through ADBC.

        Use this instead of get_records for large results.
        get_records makes one Python tuple per row, which uses approximately 10x
        more memory than the Arrow columns.
        Parameters use the psycopg2 placeholder style (``%s``); psycopg2 binds
        them on the client, because ADBC does not bind list parameters.
        """
        import adbc_driver_postgresql.dbapi
        import polars as pl

        with closing(self.get_conn()) as conn, conn.cursor() as cur:
            query = cur.mogrify(sql, parameters).decode()
        with adbc_driver_postgresql.dbapi.connect(self._libpq_dsn()) as adbc_conn:
            return pl.read_database(query, adbc_conn)

    def write_polars_df_to_postgres(
        self,
        df: pl.DataFrame,
        postgres_table_name: str,
        schema_types: dict[str, str] | None = None,
        mode: Literal["create", "append", "drop-create"] = "create",
    ) -> None:
        """Save a Polars DataFrame to a PostgreSQL table.

        Parameters
        ----------
        df: pl.DataFrame
            Polars DataFrame to save to PostgreSQL
        postgres_table_name: str
            Name of the PostgreSQL table to save the data to
        schema_types: dict[str, str] | None = None,
            A dictionary of column names and Postgres types to use when creating
            the table.
        mode: Literal["create", "append", "drop-create"] = "create"
            If "create", the table will be created before insertion (and will
            error if the table already exists). If "append", we will just append
            to a table (will error if the table doesn't exist). If
            "drop-create", the table will be dropped before creation.

        Returns
        -------
        None
            Saves the data to PostgreSQL
        """
        with tempfile.NamedTemporaryFile(suffix=".csv") as temp_file:
            # Write the data to a temporary CSV file to save memory.
            df.write_csv(temp_file.name)
            self.write_csv_file_to_postgres(
                csv_filepath=temp_file.name,
                postgres_table_name=postgres_table_name,
                schema_types=schema_types,
                mode=mode,
            )

    def write_s3_file_to_postgres(
        self,
        aws_conn_id: str,
        s3_bucket: str,
        s3_key: str,
        postgres_table_name: str,
        schema_types: dict[str, str] | None = None,
        mode: Literal["create", "append", "drop-create"] = "create",
        select_sql: str | None = None,
    ):
        """From an S3 CSV.GZ file, load into Postgres.

        Parameters
        ----------
        postgres_table_name: str
            Name of the PostgreSQL table to save the data to
        schema_types: dict[str, str] | None = None,
            A dictionary of column names and Postgres types to use when creating
            the table.
        mode: Literal["create", "append", "drop-create"] = "create"
            If "create", the table will be created before insertion (and will
            error if the table already exists). If "append", we will just append
            to a table (will error if the table doesn't exist). If
            "drop-create", the table will be dropped before creation.
        select_sql: str | None = None
            Parquet only. See write_parquet_file_to_postgres.
        """
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        s3_hook = S3Hook(aws_conn_id=aws_conn_id)

        if not (s3_key.endswith(".csv.gz") or s3_key.endswith(".csv") or s3_key.endswith(".parquet")):
            raise ValueError(f"Unsupported file type for S3 key: {s3_key}")

        # S3Hook.download_file expects a directory path, not a file path.
        with tempfile.TemporaryDirectory() as tmpdir:
            downloaded_path = s3_hook.download_file(
                key=s3_key, bucket_name=s3_bucket, local_path=tmpdir, preserve_file_name=True
            )
            self.logger.info(
                "Downloaded S3 file", s3_filepath=downloaded_path, file_bytes=Path(downloaded_path).stat().st_size
            )
            if s3_key.endswith(".parquet"):
                self.write_parquet_file_to_postgres(
                    parquet_filepath=downloaded_path,
                    postgres_table_name=postgres_table_name,
                    schema_types=schema_types,
                    mode=mode,
                    select_sql=select_sql,
                )
            else:
                self.write_csv_file_to_postgres(
                    csv_filepath=downloaded_path,
                    postgres_table_name=postgres_table_name,
                    schema_types=schema_types,
                    mode=mode,
                )

    def write_parquet_file_to_postgres(
        self,
        parquet_filepath: str,
        postgres_table_name: str,
        schema_types: dict[str, str] | None = None,
        mode: Literal["create", "append", "drop-create"] = "create",
        select_sql: str | None = None,
    ) -> None:
        """Stream a parquet file into Postgres with DuckDB's postgres extension.

        DuckDB pushes batches over COPY FROM STDIN (FORMAT BINARY) with bounded
        memory: a 1GB/202M-row nickel parquet peaked at 0.15GB RSS. Do not
        route this through polars scan_parquet -> sink_csv; that decodes row
        groups across many cores and is not memory-bounded (17GB on the same
        file).

        When schema_types is None, all columns are loaded as TEXT, the same as
        the CSV path, and downstream normalize steps do the type-casting. When
        schema_types is given, the table is created with those explicit types
        and the parquet values are cast on insert. A parquet column absent from
        schema_types errors; a schema_types column absent from the parquet is
        NULL-filled.

        When select_sql is given, it is a DuckDB SELECT over the view
        `parquet_source` (the parquet file), and its result is loaded instead
        of the raw file. Use it to filter or aggregate in DuckDB so that only
        the rows you need reach Postgres.
        """
        import duckdb

        # DDL runs through Postgres itself so type names never round-trip
        # through DuckDB's parser, and before ATTACH so DuckDB's catalog
        # snapshot sees the table.
        if mode == "drop-create":
            self.run(f"DROP TABLE IF EXISTS {postgres_table_name};")
        if mode in ("create", "drop-create") and schema_types is not None:
            column_defs = ", ".join(f"{k} {v}" for k, v in schema_types.items())
            self.run(f"CREATE TABLE {postgres_table_name} ({column_defs});")

        dsn = self._libpq_dsn()
        duck = duckdb.connect()
        # The extension download is cached in ~/.duckdb after the first task run.
        duck.execute("INSTALL postgres; LOAD postgres;")
        # preserve_insertion_order=false is what bounds memory; row order in
        # these load tables is meaningless. A plain load stays far below
        # memory_limit, but a select_sql aggregate fills it before it spills:
        # nickel's normalize peaks at ~1.1GB RSS with a 1GB limit (~2GB
        # with 2GB) and fails at 512MB. Workers share their memory between
        # tasks, so keep the limit low.
        duck.execute("SET preserve_insertion_order = false; SET threads = 4; SET memory_limit = '1GB';")
        # Spill next to the parquet, not into DuckDB's default `.tmp` in the
        # working dir.
        duck.execute(f"SET temp_directory = '{Path(parquet_filepath).parent / 'duckdb_spill'}'")
        duck.execute(f"ATTACH '{dsn}' AS pg (TYPE postgres)")
        duck.execute(f"CREATE VIEW parquet_source AS FROM read_parquet('{parquet_filepath}')")
        source = f"({select_sql})" if select_sql else "parquet_source"
        # Reads only the parquet footer metadata, not the data itself.
        num_rows, num_row_groups = duck.execute(
            "SELECT num_rows, num_row_groups FROM parquet_file_metadata(?)", [parquet_filepath]
        ).fetchone()
        self.logger.info(
            "Streaming parquet to Postgres via duckdb",
            parquet_filepath=parquet_filepath,
            postgres_table_name=postgres_table_name,
            mode=mode,
            file_bytes=Path(parquet_filepath).stat().st_size,
            rows=num_rows,
            row_groups=num_row_groups,
        )
        if mode in ("create", "drop-create") and schema_types is None:
            cols = [row[0] for row in duck.execute(f"DESCRIBE FROM {source}").fetchall()]
            # Quoted so reserved-word columns (e.g. nchs_mortality's "group") survive.
            cast_exprs = ", ".join(f'"{col}"::TEXT AS "{col}"' for col in cols)
            duck.execute(f"CREATE TABLE pg.{postgres_table_name} AS SELECT {cast_exprs} FROM {source}")
        else:
            duck.execute(f"INSERT INTO pg.{postgres_table_name} BY NAME FROM {source}")

    def write_csv_file_to_postgres(
        self,
        csv_filepath: str,
        postgres_table_name: str,
        schema_types: dict[str, str] | None = None,
        mode: Literal["create", "append", "drop-create"] = "create",
    ) -> None:
        """Write a CSV file to a PostgreSQL table.

        Parameters
        ----------
        postgres_table_name: str
            Name of the PostgreSQL table to save the data to
        schema_types: dict[str, str] | None = None,
            A dictionary of column names and Postgres types to use when creating
            the table.
        mode: Literal["create", "append", "drop-create"] = "create"
            If "create", the table will be created before insertion (and will
            error if the table already exists). If "append", we will just append
            to a table (will error if the table doesn't exist). If
            "drop-create", the table will be dropped before creation.
        """
        self.logger.info(
            "Writing CSV file to Postgres",
            csv_filepath=csv_filepath,
            postgres_table_name=postgres_table_name,
            mode=mode,
        )
        if csv_filepath.endswith(".csv.gz"):
            with gzip.open(csv_filepath, "rt", encoding="utf-8") as f:
                self.write_csv_text_to_postgres(f, postgres_table_name, schema_types=schema_types, mode=mode)
        else:
            with open(csv_filepath, "rt", encoding="utf-8") as f:
                self.write_csv_text_to_postgres(f, postgres_table_name, schema_types=schema_types, mode=mode)

    def write_csv_text_to_postgres(
        self,
        csv_reader: TextIOWrapper,
        postgres_table_name: str,
        schema_types: dict[str, str] | None = None,
        mode: Literal["create", "append", "drop-create"] = "create",
    ) -> None:
        """Efficiently upload a CSV into a postgres database.

        A critical part of the pipeline is the data loading. In our previous
        system, this was the bottleneck. To avoid repeating the same issue,
        we've implemented this method, which is a more efficient way to load
        data into Postgres. It uses the COPY command, which is much faster than
        the default method of using INSERT INTO statements.

        References:
        - Recommendation for a similar approach from Pandas:
        https://pandas.pydata.org/docs/user_guide/io.html#insertion-method
        - A rough analysis of bulk load performance in Postgres:
        https://www.cybertec-postgresql.com/en/bulk-load-performance-in-postgresql/
        - S3ToSQLOperator's insert_rows method:
        https://github.com/apache/airflow/blob/8dd60798a762bd4676f4292ce97484c61cc20179/providers/common/sql/src/airflow/providers/common/sql/hooks/sql.py#L879

        Parameters
        ----------
        csv_reader: TextIOWrapper
            A CSV file-like object (e.g. from an open file, memory, or a network
            connection). It should be at the start of the file. Assumes the CSV
            has a header.
        postgres_table_name: str
            The specific table to upload to (including the schema). It must
            match the columns and types of the streamed csv. There are no guard
            rails for this in this function. If you need something safer, use
            the write_polars_df_to_postgres in combination with
            read_file_to_polars method (the latter of which has guard rails for
            the schema).
        schema_types: dict[str, str] | None = None,
            A dictionary of column names and Postgres types to use when creating
            the table.
        mode: Literal["create", "append", "drop-create"] = "create"
            If "create", the table will be created before insertion (and will
            error if the table already exists). If "append", we will just append
            to a table (will error if the table doesn't exist). If
            "drop-create", the table will be dropped before creation.

        Returns
        -------
            None
        """
        if "." not in postgres_table_name:
            raise ValueError("postgres_table_name must include the schema name (e.g. 'schema.table')")

        # Some exports (e.g. Quartz) start with a UTF-8 BOM; strip it so the first
        # column name is clean. COPY's HEADER option skips the raw line below.
        first_line = csv_reader.readline().lstrip("\ufeff")
        header = [col.strip() for col in first_line.split(",")]
        csv_reader.seek(0)
        # The common COPY command, using the header from the CSV. FORCE_NULL
        # loads quoted empty strings ("") as NULL: some sources quote their
        # nulls, which otherwise fails the cast in non-text columns.
        columns = ",".join(header)
        copy_sql = (
            f"COPY {postgres_table_name} ({columns}) FROM STDIN WITH (FORMAT csv, HEADER, FORCE_NULL ({columns}));"
        )

        if mode == "append":
            sql_to_execute = copy_sql
        elif mode in ["create", "drop-create"]:
            if mode == "drop-create":
                drop_sql = f"DROP TABLE IF EXISTS {postgres_table_name};"
            else:
                drop_sql = ""
            # Columns are created as TEXT, then ALTERed to schema_types below.
            column_defs = [f"{k} TEXT" for k in header]
            create_table_sql = f"CREATE TABLE {postgres_table_name} ({', '.join(column_defs)});"
            if schema_types is not None:
                alter_stmts = []
                for col, col_type in schema_types.items():
                    alter_stmts.append(f"ALTER COLUMN {col} TYPE {col_type} USING {col}::{col_type}")
                alter_table_sql = f"ALTER TABLE {postgres_table_name} " + ", ".join(alter_stmts) + ";"
            else:
                alter_table_sql = ""
            sql_to_execute = f"{drop_sql}\n{create_table_sql}\n{alter_table_sql}\n{copy_sql}\n"
        else:
            raise NotImplementedError(f"Postgres upload mode {mode} is not implemented")

        # Use copy_expert to submit a user-provided COPY command. See
        # https://www.psycopg.org/docs/cursor.html#cursor.copy_expert
        conn = self.get_conn()
        cursor = conn.cursor()
        try:
            self.logger.info(sql_to_execute)
            cursor.copy_expert(sql_to_execute, csv_reader)
            conn.commit()
            self.logger.info("Loaded CSV into Postgres", postgres_table_name=postgres_table_name, rows=cursor.rowcount)
        except Exception as e:
            conn.rollback()
            raise ValueError(f"Error inserting into Postgres table: {e}")
        finally:
            cursor.close()

    @staticmethod
    def render_sql(sql: str | Path, params: dict, context: dict) -> str:  # pragma: no cover
        """Render a Jinja SQL template with params and Airflow context.

        Params are first rendered through Airflow's template engine (to
        resolve macros like ``{{ ds_nodash }}`` inside param values), then
        the SQL template is rendered with those resolved params.
        """
        if isinstance(sql, Path):
            sql = sql.read_text()

        jinja_template = Template(sql)
        context_plus = context.copy()
        # Under render_template_as_native_obj=True, Jinja's native_concat
        # renders an empty-string template to None (it concatenates zero
        # chunks). "" is a legitimate param value (e.g. signal_suffix), so
        # restore it rather than letting None leak into the SQL.
        rendered_params = {
            key: "" if value == "" else context["ti"].task.render_template(value, context)
            for key, value in params.items()
        }
        context_plus["params"] = rendered_params
        return render_template(
            jinja_template,
            context_plus,
            native=True,
        )

    def run_template(self, sql: str | Path, params: dict, context: dict, *args, **kwargs):  # pragma: no cover
        """Render a template and run the resulting SQL."""
        sql = self.render_sql(sql, params, context)
        self.run(sql, *args, **kwargs)

    def run_locked(self, check_sql: str, ddl_sql: str, name: str = "locked_sql") -> bool:
        """Execute ddl_sql under an advisory lock, skipping if check_sql returns a row.

        check_sql should return a row when the DDL has already been applied
        (i.e. it is a completion check, not a needs-work check).
        ddl_sql should embed a pg_advisory_xact_lock() call as its first statement
        so the lock is held for the duration of the DDL transaction.

        Returns True if DDL was executed, False if skipped.
        """
        if self.get_first(check_sql):
            self.logger.info("Skipping — already applied", name=name)
            return False
        self.logger.info("Executing", name=name)
        self.run(ddl_sql)
        return True
