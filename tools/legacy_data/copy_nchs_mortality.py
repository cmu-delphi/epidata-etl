# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "pandas>=3.0.1",
#     "typer>=0.15.1",
# ]
# ///
"""Copy nchs-mortality tables from the production database to a local DuckDB instance.

The shared logic, including how the huge `epimetric_full` table is read safely, lives in
`covidcast_copy.py`.
"""

from pathlib import Path

import typer
from covidcast_copy import DATA_DIR, copy_covidcast_source

app = typer.Typer()


@app.command()
def main(
    skip_latest: bool = typer.Option(False, help="Skip copying the epimetric_latest / nchs_mortality_latest tables."),
    duckdb_path: Path = typer.Option(DATA_DIR / "duckfile.db", help="Path to the local DuckDB file."),
):
    copy_covidcast_source("nchs-mortality", "nchs", "nchs_mortality", skip_latest, duckdb_path)


if __name__ == "__main__":
    app()
