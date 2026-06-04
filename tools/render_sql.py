#!/usr/bin/env python3
# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "jinja2",
#     "typer",
# ]
# ///
"""Render Jinja SQL templates with test parameters.

This script renders SQL files from the versioning directory using the same
parameters that are used in test_versioning.py. In principle, this could be
generalized to other SQL files and parameters, but, as they say, YAGNI.

Usage:
    uv run tools/render_sql.py
"""

import math
import sys
from pathlib import Path

import jinja2
import typer

app = typer.Typer(help="Render SQL files from the versioning directory.")

# Set up paths
PROJ_DIR = Path(__file__).resolve().parent.parent
SQL_DIR = PROJ_DIR / "include" / "sql" / "common" / "versioning"
OUTPUT_DIR = Path(__file__).resolve().parent / "rendered_sql"

# Parameters used in test_versioning.py
PARAMS = {
    "params": {
        "pipeline_run_schema": "test_versioning",
        "dag_schema": "test_schema",
        "column_types": {
            "key": "VARCHAR(25)",
            "value": "INT",
        },
        "primary_keys": ["key"],
        "all_columns": ["key", "value"],
        "value_columns": ["value"],
        "version_table_name": "main",
        "value_tolerance": math.sqrt(sys.float_info.epsilon),
        "userid": "pytest_user",
        "version_history_comment": "pytest_comment",
        "source_table_name": "INSERT_RAW_TABLE_NAME_HERE",
        "report_ts_nominal": "REPORT_TIMESTAMP_NOMINAL_HERE",
        "report_ts_actual": "REPORT_TIMESTAMP_ACTUAL_HERE",
    }
}


def render_sql_file(sql_file: Path, params: dict) -> str:
    """Render a Jinja SQL template with the given parameters."""
    with open(sql_file, "r") as f:
        sql = f.read()
    return jinja2.Template(sql).render(**params)


@app.command()
def render_sql():
    """Render all SQL files in the versioning directory."""
    # Create output directory
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Find all SQL files
    sql_files = sorted(SQL_DIR.glob("*.sql"))

    if not sql_files:
        print(f"No SQL files found in {SQL_DIR}")
        return

    print(f"Rendering {len(sql_files)} SQL files from {SQL_DIR}")
    print(f"Output directory: {OUTPUT_DIR}")
    print()

    for sql_file in sql_files:
        print(f"Rendering {sql_file.name}...", end=" ")
        try:
            rendered = render_sql_file(sql_file, PARAMS)
            output_file = OUTPUT_DIR / sql_file.name
            output_file.write_text(rendered)
            print(f"✓ -> {output_file.relative_to(PROJ_DIR)}")
        except Exception as e:
            print(f"✗ Error: {e}")

    print()
    print("Done!")


@app.command()
def render_one():
    sql = """
    SELECT main.*
    FROM claims_data.long_outpatient_ov__2020_10_10t19_50 AS keys
    INNER JOIN claims_data_versioned.outpatient_ov AS main
    ON
        {% for key in ["signal", "geo_type", "geo_value", "fill_method", "time_value"] -%}
            main.{{ key }} = keys.{{ key }} AND
        {% endfor -%}
        main.report_ts_nominal_end IS NULL
    """
    print(jinja2.Template(sql).render(**PARAMS["params"]))


if __name__ == "__main__":
    app()
