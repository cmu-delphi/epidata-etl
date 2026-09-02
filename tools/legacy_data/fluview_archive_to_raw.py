# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "typer>=0.12",
# ]
# ///
"""Copy the raw CDC FluView zip archive into the live S3 raw-file layout.

The archive (`_local/flu_data_archive.tar.gz`) holds one zip per CDC pull,
`ilinet_<tier>_<issue>_<YYYYMMDD>_<HHMMSS>.zip`, and CDC was pulled 15-25 times
per issue. We only want the one pull per issue that has all four geo tiers
(unless `--all-pulls`), and each selected zip is copied byte-for-byte to
`fluview/<YYYYMMDD>/<tier>_<issue>_<YYYYMMDD>T<HHMMSS>.zip` -- the same replay
layout `fluview_backfill_asset.py` reads, with the issue folded in and no
unpacking: the archive's zips are already the live raw file format, only
renamed.
"""

import re
import tarfile
from pathlib import Path
from typing import Optional

import typer

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
DEFAULT_ARCHIVE = REPO_ROOT / "_local" / "flu_data_archive.tar.gz"
DEFAULT_OUT_DIR = REPO_ROOT / "_local" / "bucket_merge"
DEFAULT_MIN_ISSUE = 201740

TIERS = ("nat", "hhs", "cen", "sta")
ZIP_NAME_RE = re.compile(r"ilinet_(nat|hhs|cen|sta)_(\d{6})_(\d{8})_(\d{6})\.zip$")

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
    """Stream member names out of the tar, parsing the ones that look like ILINet zips."""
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


def select_pulls(infos: list[ZipInfo], min_issue: int, all_pulls: bool) -> dict[int, set[str]]:
    """Pick which zip members to extract, per issue.

    With all_pulls, every zip for every issue >= min_issue. Otherwise, per
    issue, the latest pull that has all four geo tiers -- falling back to the
    latest pull at all (with a warning) if no pull has all four.
    """
    by_issue: dict[int, dict[tuple[str, str], dict[str, str]]] = {}
    for info in infos:
        if info.issue < min_issue:
            continue
        pull_key = (info.pull_date, info.pull_time)
        by_issue.setdefault(info.issue, {}).setdefault(pull_key, {})[info.tier] = info.member_name

    selected: dict[int, set[str]] = {}
    for issue, pulls in sorted(by_issue.items()):
        if all_pulls:
            selected[issue] = {name for tiers in pulls.values() for name in tiers.values()}
            continue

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
        selected[issue] = set(chosen_tiers.values())
    return selected


def extract_selected(archive: Path, selected_names: set[str], out_dir: Path, dry_run: bool) -> tuple[int, int]:
    """Second pass: copy the selected zips out of the tar into the live S3 layout, verbatim."""
    zips_read = 0
    zips_written = 0
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar:
            if member.name not in selected_names:
                continue
            zips_read += 1
            if zips_read % 500 == 0:
                typer.echo(f"...copied {zips_read}/{len(selected_names)} selected zips")

            tier, issue_str, pull_date, pull_time = ZIP_NAME_RE.search(member.name).groups()
            out_path = out_dir / "fluview" / pull_date / f"{tier}_{issue_str}_{pull_date}T{pull_time}.zip"
            if dry_run:
                zips_written += 1
                continue
            out_path.parent.mkdir(parents=True, exist_ok=True)
            zip_bytes = tar.extractfile(member).read()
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
    selected_names = {name for names in selected.values() for name in names}
    typer.echo(f"Selected {len(selected)} issues, {len(selected_names)} zips to extract")

    zips_read, zips_written = extract_selected(archive, selected_names, out_dir, dry_run)

    issues = sorted(selected)
    typer.echo("--- summary ---")
    typer.echo(f"zips read: {zips_read}")
    typer.echo(f"zips written: {zips_written}")
    if issues:
        typer.echo(f"issue range: {issues[0]} .. {issues[-1]}")


if __name__ == "__main__":
    app()
