# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "plotly",
#     "polars",
#     "typer",
# ]
# ///
"""Visualize versioning test scenarios as interactive timelines.

Reads the scenario directories that tests/common/test_versioning_scenarios.py writes to
tests/data/full/versioning/, so run that test first.

This tool creates a plotly visualization showing:
- X-axis: Source timestamp (when data claims to be from)
- Y-axis: Pipeline timestamp (when we learned about it)
- Scatter points: Individual insertions (forward data on diagonal, patches above)
- Horizontal bars: Version ranges resulting from insertions
- Color-coded by key, with hover info showing details
"""

from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Annotated

import plotly.graph_objects as go
import polars as pl
import typer
from plotly.subplots import make_subplots

app = typer.Typer(help="Visualize versioning test data as interactive timelines.")


def parse_filename_ts(filename: str) -> tuple[str, str]:
    """Extract source and pipeline timestamps from IPTest filename.

    IPTest_{source_ts:YYYYMMDD}v{pipeline_ts:YYYYMMDD}.csv -> (source_ts:YYYY-MM-DD, pipeline_ts:YYYY-MM-DD).
    """
    name = filename.replace(".csv", "").replace("IPTest_", "")
    source_part, pipeline_part = name.split("v")
    source_ts = f"{source_part[:4]}-{source_part[4:6]}-{source_part[6:8]}"
    pipeline_ts = f"{pipeline_part[:4]}-{pipeline_part[4:6]}-{pipeline_part[6:8]}"
    return source_ts, pipeline_ts


def parse_test_files(test_dir: Path):
    """Parse IPTest_*.csv files to extract insertion events."""
    insertions = []
    for filepath in test_dir.glob("IPTest_*.csv"):
        df = pl.read_csv(filepath)
        report_ts_nominal_ts, report_ts_actual_ts = parse_filename_ts(filepath.name)
        report_ts_nominal_dt = datetime.strptime(report_ts_nominal_ts, "%Y-%m-%d")
        report_ts_actual_dt = datetime.strptime(report_ts_actual_ts, "%Y-%m-%d")
        for row in df.iter_rows(named=True):
            insertions.append(
                {
                    "file": filepath,
                    "key": row["key"],
                    "value": row["value"],
                    "report_ts_nominal": report_ts_nominal_dt,
                    "report_ts_actual": report_ts_actual_dt,
                    "is_patch": report_ts_nominal_dt != report_ts_actual_dt,
                }
            )

    return insertions


def ensure_datetime(dt):
    """Convert date to datetime if needed."""
    if dt is None:
        return None
    if isinstance(dt, datetime):
        return dt
    if isinstance(dt, date):
        return datetime.combine(dt, datetime.min.time())
    return dt


DEFAULT_VERSIONING_DIR = Path(__file__).parent.parent / "tests/data/full/versioning"
RUN_TESTS_HINT = "Run `uv run pytest tests/common/test_versioning_scenarios.py` first to write the scenarios."


def _visualize_one(test_data_dir: Path, snapshot_file: Path | None, output: Path | None) -> None:
    """Visualize a single scenario directory."""
    if snapshot_file is None:
        snapshot_file = test_data_dir / "expected_timeline.csv"

    if not snapshot_file.exists():
        typer.echo(f"Error: Snapshot file not found: {snapshot_file}", err=True)
        raise typer.Exit(1)

    if output is None:
        output = test_data_dir / f"visualization_{test_data_dir.name}.html"

    # Parse data
    typer.echo(f"Parsing test files from: {test_data_dir}")
    insertions = parse_test_files(test_data_dir)
    typer.echo(f"Found {len(insertions)} insertion events")

    typer.echo(f"Parsing snapshot from: {snapshot_file}")
    snapshot_df = pl.read_csv(snapshot_file, try_parse_dates=True)
    typer.echo(f"Found {len(snapshot_df)} version ranges")

    # Parse snapshot data
    version_ranges = []
    for row in snapshot_df.iter_rows(named=True):
        version_ranges.append(
            {
                "key": row["key"],
                "report_ts_nominal_start": ensure_datetime(row["report_ts_nominal_start"]),
                "report_ts_nominal_end": ensure_datetime(row["report_ts_nominal_end"]),
                "value": row.get("value") or row.get("val"),
                "pipeline_run_id": row.get("pipeline_run_id", ""),
                "report_ts_actual": ensure_datetime(row["report_ts_actual"]),
                "comments": row.get("comments", "") or row.get("case_type", ""),
                "split": row.get("split", False),
                "split_val": row.get("split_val", None),
            }
        )

    # Get unique keys for color mapping
    unique_keys = sorted(set([r["key"] for r in version_ranges]))
    color_map = {key: f"hsl({i * 360 / len(unique_keys)}, 70%, 50%)" for i, key in enumerate(unique_keys)}

    # Create subplots - one per key
    fig = make_subplots(
        rows=len(unique_keys),
        cols=1,
        subplot_titles=[f"{key}" for key in unique_keys],
        vertical_spacing=0.03,
        shared_xaxes=True,
    )

    # Map key to row number
    key_to_row = {key: i + 1 for i, key in enumerate(unique_keys)}

    # Calculate actual data range (excluding NULL closing dates)
    all_dates = []
    for vr in version_ranges:
        all_dates.append(vr["report_ts_nominal_start"])
        if vr["report_ts_nominal_end"] is not None:
            all_dates.append(vr["report_ts_nominal_end"])
        all_dates.append(vr["report_ts_actual"])

    # Add x-axis padding on plot sides.
    if all_dates:
        min_date = min(all_dates) - timedelta(days=5)
        max_date = max(all_dates) + timedelta(days=5)
    else:
        min_date = None
        max_date = None

    # Add insertion points as scatter markers
    for ins in insertions:
        key = ins["key"]
        source_ts = ins["report_ts_nominal"]
        pipeline_ts = ins["report_ts_actual"]
        value = ins["value"]
        is_patch = ins["is_patch"]

        hover_text = (
            f"INSERTION<br>"
            f"Key: {key}<br>"
            f"Value: {value}<br>"
            f"Source TS: {source_ts}<br>"
            f"Pipeline TS: {pipeline_ts}<br>"
            f"Type: {'PATCH' if is_patch else 'FORWARD'}<br>"
            f"File: {ins['file']}"
        )

        fig.add_trace(
            go.Scatter(
                x=[source_ts],
                y=[pipeline_ts],
                mode="markers",
                marker=dict(
                    size=12,
                    symbol="diamond" if is_patch else "circle",
                    color=color_map.get(key, "gray"),
                    line=dict(width=2, color="black" if is_patch else "white"),
                ),
                name=f"{key} (insertion)",
                legendgroup=key,
                showlegend=False,
                hovertext=hover_text,
                hoverinfo="text",
            ),
            row=key_to_row[key],
            col=1,
        )

    # Add version ranges as horizontal bars
    for vr in version_ranges:
        key = vr["key"]
        opening = vr["report_ts_nominal_start"]
        closing = vr["report_ts_nominal_end"]
        pipeline_ts = vr["report_ts_actual"]
        value = vr["value"]

        # Handle report_ts_nominal_end = NULL (open-ended ranges)
        # Use max_date for visualization instead of a placeholder
        display_closing = closing if closing is not None else max_date
        line_dash = "dash" if closing is None else "solid"

        # Duration of the range
        x_start = opening
        x_end = display_closing
        y_position = pipeline_ts

        # Create hover text
        hover_text = (
            f"Key: {key}<br>"
            f"Value: {value}<br>"
            f"Opening: {opening}<br>"
            f"Closing: {closing if vr['report_ts_nominal_end'] is not None else 'NULL'}<br>"
            f"Pipeline Run ID: {vr['pipeline_run_id']}<br>"
            f"Pipeline Timestamp: {pipeline_ts}<br>"
            f"Comments: {vr['comments']}"
        )

        # Draw horizontal bar
        fig.add_trace(
            go.Scatter(
                x=[x_start, x_end],
                y=[y_position, y_position],
                mode="lines+markers",
                line=dict(color=color_map[key], width=3, dash=line_dash),
                marker=dict(size=8, symbol="circle"),
                name=key,
                legendgroup=key,
                showlegend=False,
                hovertext=hover_text,
                hoverinfo="text",
            ),
            row=key_to_row[key],
            col=1,
        )

        # Add value annotation
        mid_x = x_start + (x_end - x_start) / 2
        fig.add_annotation(
            x=mid_x,
            y=y_position,
            text=str(value),
            showarrow=False,
            font=dict(size=10, color="white"),
            bgcolor=color_map[key],
            opacity=0.8,
            row=key_to_row[key],
            col=1,
        )

    # Add diagonal line to each subplot
    if min_date and max_date:
        for row_idx in range(1, len(unique_keys) + 1):
            fig.add_trace(
                go.Scatter(
                    x=[min_date, max_date],
                    y=[min_date, max_date],
                    mode="lines",
                    line=dict(color="gray", width=1, dash="dash"),
                    name="Forward Data Line (Y=X)" if row_idx == 1 else None,
                    showlegend=(row_idx == 1),
                    hoverinfo="skip",
                ),
                row=row_idx,
                col=1,
            )

    # Count insertions
    forward_count = sum(1 for ins in insertions if not ins["is_patch"])
    patch_count = sum(1 for ins in insertions if ins["is_patch"])

    # Update layout
    title_text = (
        f"Versioning Data Lifelines: {test_data_dir.name}<br>"
        f"<sub>Forward insertions: {forward_count} (circles on diagonal) | "
        f"Patches: {patch_count} (diamonds above diagonal) | "
        f"Version ranges: {len(version_ranges)} (horizontal bars)</sub>"
    )

    fig.update_layout(
        title=title_text,
        hovermode="closest",
        height=600 * len(unique_keys),  # Adjust height based on number of keys
        showlegend=True,
    )

    # Update x and y axis labels for all subplots and set x-axis range
    for i, key in enumerate(unique_keys, start=1):
        fig.update_xaxes(
            title_text="Source Timestamp",
            row=i,
            col=1,
            range=[min_date, max_date] if min_date and max_date else None,
        )
        fig.update_yaxes(title_text="Pipeline Timestamp", row=i, col=1)

    # Save to HTML
    fig.write_html(output)
    typer.echo(f"Visualization saved to: {output}")

    # Print summary statistics
    typer.echo("\n=== Summary ===")
    typer.echo(f"Total version ranges: {len(version_ranges)}")
    typer.echo(f"Unique keys: {len(unique_keys)}")
    typer.echo(f"Keys: {', '.join(unique_keys)}")

    # Count case types from comments
    case_type_counts = {}
    for vr in version_ranges:
        comments = vr["comments"]
        # Try to extract case type from comments
        if "Inserted:" in comments:
            # Parse patterns like "Inserted: 1" or "Inserted (split_right_unbounded): 1"
            if "(" in comments and ")" in comments:
                start = comments.find("(") + 1
                end = comments.find(")")
                case_type = comments[start:end]
            else:
                case_type = "insert"

            case_type_counts[case_type] = case_type_counts.get(case_type, 0) + 1

        if "Updated (" in comments:
            # Parse patterns like "Updated (to close): 2"
            parts = comments.split("Updated (")
            for part in parts[1:]:
                case_type = part.split(")")[0]
                case_type_counts[case_type] = case_type_counts.get(case_type, 0) + 1

    typer.echo("\n=== Case Types Triggered (from comments) ===")
    for case_type, count in sorted(case_type_counts.items()):
        typer.echo(f"  {case_type}: {count}")

    return fig


@app.command()
def create_visualization(
    test_data_dir: Annotated[
        Path | None,
        typer.Argument(
            help="Scenario name or directory containing IPTest_*.csv files. Defaults to all scenarios in tests/data/full/versioning/."
        ),
    ] = None,
    snapshot_file: Annotated[
        Path | None,
        typer.Option(
            help="Path to expected_timeline.csv with version ranges. Defaults to expected_timeline.csv in test_data_dir."
        ),
    ] = None,
    output: Annotated[
        Path | None,
        typer.Option(help="Output HTML file. Defaults to visualization.html inside the scenario directory."),
    ] = None,
):
    """Create an interactive visualization of versioning data.

    With no arguments, generates a visualization for every scenario in
    tests/data/full/versioning/, saving visualization.html into each scenario directory.
    """
    if test_data_dir is None:
        if not DEFAULT_VERSIONING_DIR.exists():
            typer.echo(f"Error: {DEFAULT_VERSIONING_DIR} not found. {RUN_TESTS_HINT}", err=True)
            raise typer.Exit(1)
        scenario_dirs = sorted(d for d in DEFAULT_VERSIONING_DIR.iterdir() if d.is_dir())
        for scenario_dir in scenario_dirs:
            typer.echo(f"\n--- {scenario_dir.name} ---")
            _visualize_one(scenario_dir, snapshot_file=None, output=None)
    else:
        # A bare scenario name resolves to its directory under tests/data/full/versioning/.
        if not test_data_dir.exists() and len(test_data_dir.parts) == 1:
            test_data_dir = DEFAULT_VERSIONING_DIR / test_data_dir
        if not test_data_dir.exists():
            typer.echo(f"Error: {test_data_dir} not found. {RUN_TESTS_HINT}", err=True)
            raise typer.Exit(1)
        _visualize_one(test_data_dir, snapshot_file=snapshot_file, output=output)


if __name__ == "__main__":
    app()
