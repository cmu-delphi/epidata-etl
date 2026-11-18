"""`etl sftp`: the claims SFTP server. Uses the CLAIMS_* env vars, not profiles."""

import os
from collections import defaultdict
from typing import Optional

import typer

app = typer.Typer(help="Claims SFTP: list and download.", no_args_is_help=True)

SFTP_DIR = os.getenv("CLAIMS_DIR", "")  # the vendor directory on the server, e.g. /<vendor>/receiving


def _sftp_connect():
    import paramiko

    required = ["CLAIMS_HOST", "CLAIMS_USER", "CLAIMS_PASS", "CLAIMS_DIR"]
    missing = [k for k in required if not os.getenv(k)]
    if missing:
        typer.echo(f"Missing env vars (load them via direnv): {', '.join(missing)}", err=True)
        raise typer.Exit(1)
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    client.connect(
        hostname=os.getenv("CLAIMS_HOST"),
        port=2222,
        username=os.getenv("CLAIMS_USER"),
        password=os.getenv("CLAIMS_PASS"),
        timeout=5,
    )
    return client


@app.command()
def ls(
    n: int = typer.Option(10, help="Number of recent files to show (ignored with --date/--start-date/--end-date)."),
    date: Optional[str] = typer.Option(None, help="Show only files on this date (YYYY-MM-DD)."),
    start_date: Optional[str] = typer.Option(None, help="Show files on or after this date (YYYY-MM-DD)."),
    end_date: Optional[str] = typer.Option(None, help="Show files on or before this date (YYYY-MM-DD)."),
    source_filter: Optional[str] = typer.Option(None, "--source", help="Filter by group: inpatient or outpatient."),
):
    """List files on the claims SFTP server, newest first, with per-year counts."""
    import pendulum
    from dags.delphi_claims_data.utils.claims_utils import parse_claims_ftp_filename

    if source_filter and source_filter not in ("inpatient", "outpatient"):
        typer.echo(f"--source must be 'inpatient' or 'outpatient', got '{source_filter}'")
        raise typer.Exit(1)

    client = _sftp_connect()
    sftp = client.open_sftp()
    sftp.chdir(SFTP_DIR)

    parsed = []
    for f in sftp.listdir_attr():
        try:
            meta = parse_claims_ftp_filename(f)
            if meta:
                parsed.append((meta.date, meta.source, f.filename, f.st_size))
        except ValueError:
            continue
    client.close()
    parsed.sort(key=lambda x: x[0], reverse=True)

    if date:
        day = pendulum.from_format(date, "YYYY-MM-DD").date()
        parsed = [row for row in parsed if row[0].date() == day]
    if start_date:
        start_day = pendulum.from_format(start_date, "YYYY-MM-DD").date()
        parsed = [row for row in parsed if row[0].date() >= start_day]
    if end_date:
        end_day = pendulum.from_format(end_date, "YYYY-MM-DD").date()
        parsed = [row for row in parsed if row[0].date() <= end_day]
    if source_filter:
        parsed = [row for row in parsed if source_filter in row[1].lower()]

    display = parsed if (date or start_date or end_date) else parsed[:n]

    if parsed:
        print(f"Min date: {parsed[-1][0].format('YYYY-MM-DD')}  Max date: {parsed[0][0].format('YYYY-MM-DD')}")

    for dt, source, filename, size in display:
        print(f"{dt.format('YYYY-MM-DD HH:mm')}  {source:30s}  {size:>12,}  {filename}")
    print(f"\nShowing {len(display)} of {len(parsed)} matched files")

    seen = set()
    counts: dict = defaultdict(lambda: defaultdict(int))
    for dt, source, _filename, _ in parsed:
        key = (source, dt.format("YYYY-MM-DDTHH:mm"))
        if key in seen:
            continue
        seen.add(key)
        group = "inpatient" if "inpatient" in source.lower() else "outpatient"
        counts[dt.year][group] += 1

    print("\nFiles per year per group (chunks deduplicated):")
    for year in sorted(counts):
        parts = "  ".join(f"{g}: {counts[year][g]}" for g in sorted(counts[year]))
        print(f"  {year}  {parts}")


@app.command()
def get(filename: str = typer.Argument(help="Filename to download from CLAIMS_DIR")):
    """Download a single file from the claims SFTP server."""
    client = _sftp_connect()
    sftp = client.open_sftp()
    sftp.chdir(SFTP_DIR)
    sftp.get(filename, filename)
    client.close()
    print(f"Downloaded {filename}")
