# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "boto3>=1.42.87",
#     "jinja2>=3.1",
#     "paramiko>=4.0.0",
#     "pendulum>=3.2.0",
#     "polars>=1.39.3",
#     "psycopg[binary]>=3.3.3",
#     "requests>=2.33.1",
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
from tools.etlkit import airflow, compress_versions, pg, regression, s3, sftp

app = typer.Typer(
    help="Delphi ETL ops: Postgres, S3, SFTP, Airflow and the local regression harness.", no_args_is_help=True
)
app.add_typer(pg.app, name="pg")
app.add_typer(s3.app, name="s3")
app.add_typer(sftp.app, name="sftp")
app.add_typer(airflow.app, name="airflow")
app.add_typer(regression.app, name="regression")
app.add_typer(compress_versions.app, name="compress-versions")

if __name__ == "__main__":
    app()
