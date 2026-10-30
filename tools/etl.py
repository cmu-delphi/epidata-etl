# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "boto3>=1.42.87",
#     "paramiko>=4.0.0",
#     "pendulum>=3.2.0",
#     "polars>=1.39.3",
#     "psycopg2-binary>=2.9.11",
#     "typer>=0.24.1",
# ]
# ///
"""Delphi ETL ops CLI. Commands live in tools/etlkit/, one module per group.

Credentials come from the environment (load them via direnv/.envrc). `--profile
local|dev|prod` picks the Postgres target and S3 bucket; see etlkit/profiles.py.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import typer
from tools.etlkit import archive, oneoff, pg, s3, sftp

app = typer.Typer(help="Delphi ETL ops: Postgres, S3, SFTP and archive utilities.", no_args_is_help=True)
app.add_typer(pg.app, name="pg")
app.add_typer(s3.app, name="s3")
app.add_typer(sftp.app, name="sftp")
app.add_typer(archive.app, name="archive")
app.add_typer(oneoff.app, name="oneoff")

if __name__ == "__main__":
    app()
