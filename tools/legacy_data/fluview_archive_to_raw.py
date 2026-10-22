# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "typer>=0.12",
# ]
# ///
"""Copy the legacy CDC FluView zip archive into the live S3 layout.

The archive (`_local/flu_data_archive.tar.gz`) holds one zip per geo tier per
pull, `ilinet_<tier>_<issue>_<YYYYMMDD>_<HHMMSS>.zip`, with 15-25 pulls per
issue. By default the last pull per issue that has all four geo tiers is kept
(`--all-pulls` keeps every pull). In the default mode, each selected zip's
bytes come from that last full pull, but it is keyed by the issue's *first*
pull date across the archive at a fixed midnight time (matching the legacy
`release_date`); `--all-pulls` keeps each zip's own real pull date and time.
The last pull is used because CDC sometimes revises an issue mid-week (a
placeholder or missing file filled in later); legacy's final state is the last
pull. Pulls in EXCLUDED_PULLS are skipped: CDC's metadata (which names the
issue) can lag its data, so a pull can carry the next week's release under the
old issue label. Extraction fails if a chosen zip holds a week past its issue.
The output path is `fluview/<YYYYMMDD>/<tier>_<issue>_<YYYYMMDD>T<HHMMSS>.zip`,
which `fluview_backfill_asset.py` reads. See dags/delphi_fluview/README.md
("Legacy replay").
"""

import io
import re
import tarfile
import zipfile
from pathlib import Path
from typing import Optional

import typer

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
DEFAULT_ARCHIVE = REPO_ROOT / "_local" / "flu_data_archive.tar.gz"
DEFAULT_OUT_DIR = REPO_ROOT / "_local" / "prod_bucket_mirror"
DEFAULT_MIN_ISSUE = 201740

TIERS = ("nat", "hhs", "cen", "sta")
ZIP_NAME_RE = re.compile(r"ilinet_(nat|hhs|cen|sta)_(\d{6})_(\d{8})_(\d{6})\.zip$")

# Pulls whose CSVs already hold the next issue's release under the old label
# (issue, pull_date, pull_time). 202536's last pull carried week 37, published
# 2025-09-19, before the metadata rolled the issue over at midnight.
EXCLUDED_PULLS = {(202536, "20250919", "160001")}

app = typer.Typer(add_completion=False)


class ZipInfo:
    __slots__ = ("member_name", "tier", "issue", "pull_date", "pull_time")

    def __init__(self, member_name: str, tier: str, issue: int, pull_date: str, pull_time: str):
        self.member_name = member_name
        self.tier = tier
        self.issue = issue
        self.pull_date = pull_date
        self.pull_time = pull_time


def collect_zip_infos(archive: Path, limit: Optional[int]) -> list[ZipInfo]:
    """Stream member names out of the tar, parsing the ones named like archive zips."""
    infos: list[ZipInfo] = []
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar:
            if not member.isfile():
                continue
            match = ZIP_NAME_RE.search(member.name)
            if match is None:
                continue
            tier, issue_str, pull_date, pull_time = match.groups()
            infos.append(ZipInfo(member.name, tier, int(issue_str), pull_date, pull_time))
            if limit is not None and len(infos) >= limit:
                break
    return infos


def select_pulls(infos: list[ZipInfo], min_issue: int, all_pulls: bool) -> dict[str, str]:
    """Pick which zip members to copy, per issue, and the output stamp for each.

    With all_pulls, every zip for every issue >= min_issue, keyed by its own
    real pull date/time. Otherwise, per issue, the last pull that has all four
    geo tiers (falling back to the last pull at all, with a warning, if none
    has all four) is selected, but keyed by the issue's first pull date across
    the archive at midnight (matching the legacy `release_date`). Two issues
    sharing a first pull date would collide on one output path, so that's
    checked for and fails loudly.
    """
    by_issue: dict[int, dict[tuple[str, str], dict[str, str]]] = {}
    for info in infos:
        if info.issue < min_issue or (info.issue, info.pull_date, info.pull_time) in EXCLUDED_PULLS:
            continue
        pull_key = (info.pull_date, info.pull_time)
        by_issue.setdefault(info.issue, {}).setdefault(pull_key, {})[info.tier] = info.member_name

    selected: dict[str, str] = {}
    for issue, pulls in sorted(by_issue.items()):
        if all_pulls:
            for (pull_date, pull_time), tiers in pulls.items():
                stamp = f"{pull_date}T{pull_time}"
                for name in tiers.values():
                    selected[name] = stamp
            continue

        first_date = min(pull_date for pull_date, _ in pulls)
        complete_pulls = {key: tiers for key, tiers in pulls.items() if set(TIERS) <= tiers.keys()}
        if complete_pulls:
            chosen_key = max(complete_pulls)
            chosen_tiers = complete_pulls[chosen_key]
        else:
            chosen_key = max(pulls)
            chosen_tiers = pulls[chosen_key]
            typer.echo(
                f"Warning: issue {issue} has no pull with all 4 tiers; "
                f"using latest pull {chosen_key} with tiers {sorted(chosen_tiers)}",
                err=True,
            )
        stamp = f"{first_date}T000000"
        for name in chosen_tiers.values():
            selected[name] = stamp

    if not all_pulls:
        date_to_issues: dict[str, set[int]] = {}
        for issue, pulls in by_issue.items():
            first_date = min(pull_date for pull_date, _ in pulls)
            date_to_issues.setdefault(first_date, set()).add(issue)
        collisions = {date: issues for date, issues in date_to_issues.items() if len(issues) > 1}
        if collisions:
            for date, issues in sorted(collisions.items()):
                typer.echo(f"Collision: source_date {date} claimed by issues {sorted(issues)}", err=True)
            raise typer.Exit(code=1)

    return selected


def max_ilinet_week(zip_bytes: bytes) -> int:
    """Latest YEARWEEK in the zip's ILINet.csv; rows before the header are skipped."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        lines = zf.read("ILINet.csv").decode("utf-8", "replace").splitlines()
    weeks = []
    for line in lines:
        cols = line.split(",")
        if len(cols) > 3 and cols[2].isdigit() and cols[3].isdigit():
            weeks.append(int(cols[2]) * 100 + int(cols[3]))
    return max(weeks)


def extract_selected(archive: Path, selected: dict[str, str], out_dir: Path, dry_run: bool) -> tuple[int, int]:
    """Second pass over the tar: copy the selected zips into the live S3 layout, keyed by their output stamp.

    Fails if a zip's ILINet data runs past its issue label, which means the pull
    belongs in EXCLUDED_PULLS.
    """
    zips_read = 0
    zips_written = 0
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar:
            if member.name not in selected:
                continue
            zips_read += 1
            if zips_read % 500 == 0:
                typer.echo(f"...copied {zips_read}/{len(selected)} selected zips")

            tier, issue_str, _, _ = ZIP_NAME_RE.search(member.name).groups()
            stamp = selected[member.name]
            date = stamp[:8]
            out_path = out_dir / "fluview" / date / f"{tier}_{issue_str}_{stamp}.zip"
            if dry_run:
                zips_written += 1
                continue
            out_path.parent.mkdir(parents=True, exist_ok=True)
            zip_bytes = tar.extractfile(member).read()
            week = max_ilinet_week(zip_bytes)
            if week > int(issue_str):
                raise RuntimeError(f"{member.name} holds week {week} past issue {issue_str}; add it to EXCLUDED_PULLS")
            out_path.write_bytes(zip_bytes)
            zips_written += 1
    return zips_read, zips_written


@app.command()
def main(
    archive: Path = typer.Option(DEFAULT_ARCHIVE, help="Path to the flu_data_archive.tar.gz tarball."),
    out_dir: Path = typer.Option(DEFAULT_OUT_DIR, help="Directory to write raw files under."),
    min_issue: int = typer.Option(DEFAULT_MIN_ISSUE, help="Only extract issues >= this value."),
    all_pulls: bool = typer.Option(False, help="Extract every pull instead of just the best one per issue."),
    limit: Optional[int] = typer.Option(None, help="Stop after collecting this many matching zip names (testing)."),
    dry_run: bool = typer.Option(False, help="Select and log files without writing anything."),
) -> None:
    infos = collect_zip_infos(archive, limit)
    selected = select_pulls(infos, min_issue, all_pulls)
    issues = sorted({int(ZIP_NAME_RE.search(name).group(2)) for name in selected})
    typer.echo(f"Selected {len(issues)} issues, {len(selected)} zips to extract")

    zips_read, zips_written = extract_selected(archive, selected, out_dir, dry_run)

    typer.echo("--- summary ---")
    typer.echo(f"zips read: {zips_read}")
    typer.echo(f"zips written: {zips_written}")
    if issues:
        typer.echo(f"issue range: {issues[0]} .. {issues[-1]}")


if __name__ == "__main__":
    app()
