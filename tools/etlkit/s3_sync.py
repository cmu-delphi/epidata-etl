"""An rsync-like sync over the profile system.

Endpoints are either a local path or "<profile>:<prefix>" (e.g. prod:geomap/).
`sync` is the entry point for `etl s3 sync`; `upload_archive` wraps it for the source CLIs' upload commands.
"""

import contextlib
import gzip
import hashlib
import math
import os
from collections import Counter, defaultdict
from pathlib import Path
from typing import Optional

import typer
from tools.etlkit.profiles import Profile, aws_session


def parse_location(loc: str) -> tuple[Optional[Profile], str]:
    """Parse a sync endpoint: '<profile>:<prefix>' -> (Profile, prefix); else (None, local_path).

    A bare 'name:' that is not a profile is an error, so a typo or a profile missing on
    this branch can't silently become a local directory. Write './name:...' for a local
    path with a colon in its first component.
    """
    head, sep, tail = loc.partition(":")
    if not sep or "/" in head:
        return None, loc
    with contextlib.suppress(ValueError):
        return Profile(head), tail
    profiles = ", ".join(p.value for p in Profile)
    typer.echo(f"{head!r} in {loc!r} is not a profile ({profiles}). For a local path, write './{loc}'.", err=True)
    raise typer.Exit(1)


def norm_prefix(prefix: str) -> str:
    """Normalize an S3 prefix to '' or a trailing-slash 'dir/' form for key joining."""
    prefix = prefix.lstrip("/")
    if prefix and not prefix.endswith("/"):
        prefix += "/"
    return prefix


def refuse_empty_delete_source(source: str) -> None:
    """Stop a --delete sync whose source is empty, so it can't prune the whole destination."""
    typer.echo(f"--delete with an empty source ({source}) would delete the whole destination; refusing.", err=True)
    raise typer.Exit(1)


def remote_objects(client, bucket: str, prefix: str) -> dict[str, dict]:
    """Return {key: object_summary} for every object under PREFIX."""
    out: dict[str, dict] = {}
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents") or []:
            out[obj["Key"]] = obj
    return out


def local_md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


_MIB = 1 << 20


def _multipart_etag(path: Path, part_size: int) -> str:
    """The ETag S3 gives PATH if uploaded in PART_SIZE parts: md5 of the part md5s, plus '-<parts>'."""
    digests = []
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(part_size), b""):
            digests.append(hashlib.md5(chunk).digest())
    return f"{hashlib.md5(b''.join(digests)).hexdigest()}-{len(digests)}"


def _multipart_matches(path: Path, etag: str) -> bool:
    """True if PATH reproduces the multipart ETAG.

    S3 doesn't store the part size, so this assumes the 8 MiB default that boto3 and
    the AWS CLI use. Objects uploaded with another part size never match, so they
    are transferred rather than skipped.
    """
    parts = int(etag.rsplit("-", 1)[1])
    part_size = 8 * _MIB
    return math.ceil(path.stat().st_size / part_size) == parts and _multipart_etag(path, part_size) == etag


def _gz_content_md5(fh) -> str:
    """md5 of the decompressed bytes of a gzip stream."""
    h = hashlib.md5()
    with gzip.GzipFile(fileobj=fh) as gz:
        for chunk in iter(lambda: gz.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _differs(local_path: Path, remote_obj: Optional[dict], fetch=None) -> bool:
    """True if LOCAL_PATH should be (re)transferred vs REMOTE_OBJ (missing/size/ETag mismatch).

    For .gz keys whose size matches but ETag does not, FETCH(key) -> file-like is
    used to compare decompressed content, since re-gzipping the same bytes changes
    the header (and hence the ETag) without changing the data.
    """
    if remote_obj is None or not local_path.exists():
        return True
    if remote_obj["Size"] != local_path.stat().st_size:
        return True
    etag = remote_obj["ETag"].strip('"')
    # Multipart ETags ("<md5>-<parts>") aren't a plain md5 of the object.
    if "-" in etag:
        if _multipart_matches(local_path, etag):
            return False
    elif local_md5(local_path) == etag:
        return False
    if fetch is None or not remote_obj["Key"].endswith(".gz"):
        return True
    with open(local_path, "rb") as fh:
        local_hash = _gz_content_md5(fh)
    return _gz_content_md5(fetch(remote_obj["Key"])) != local_hash


def _s3_fetcher(client, bucket: str):
    """Return fetch(key) -> streaming body for _differs' content comparison."""
    return lambda key: client.get_object(Bucket=bucket, Key=key)["Body"]


# Per-file upload-sync actions. add/update both transfer; splitting them lets the
# --by-dir view flag *changed* files (surprising in a raw archive) apart from new ones.
SYNC_ACTIONS = ("add", "update", "skip", "delete")


def plan_sync_up(
    files: list[Path], base: Path, prefix: str, remote: dict[str, dict], *, delete: bool, fetch=None
) -> list[tuple[str, str, Optional[Path]]]:
    """Reconcile local FILES against REMOTE into a [(key, action, local_path)] plan.

    action is one of add (new key), update (key exists, content differs), skip
    (identical), delete (remote key with no local counterpart; only when delete).
    """
    plan: list[tuple[str, str, Optional[Path]]] = []
    wanted: set[str] = set()
    for f in sorted(files):
        key = prefix + f.relative_to(base).as_posix()
        wanted.add(key)
        obj = remote.get(key)
        if obj is None:
            plan.append((key, "add", f))
        elif _differs(f, obj, fetch):
            plan.append((key, "update", f))
        else:
            plan.append((key, "skip", f))
    if delete:
        for key in sorted(set(remote) - wanted):
            plan.append((key, "delete", None))
    return plan


def _render_sync_plan(plan: list[tuple[str, str, Optional[Path]]], *, by_dir: bool) -> None:
    """Print the plan: streaming (transfers first, deletes last) or grouped by directory."""
    if not by_dir:
        for key, action, _ in plan:
            verb = "upload" if action in ("add", "update") else action
            print(f"  {verb:6} {key}")
        return
    groups: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for key, action, _ in plan:
        directory, _, name = key.rpartition("/")
        groups[directory].append((name, action))
    for directory in sorted(groups):
        rows = sorted(groups[directory])
        counts = Counter(a for _, a in rows)
        summary = " ".join(f"{a}={counts[a]}" for a in SYNC_ACTIONS if counts[a])
        print(f"\n{directory}/  ({summary})")
        for name, action in rows:
            print(f"  {action:7} {name}")


def sync_up(
    src: Path, patterns: list[str], profile: Profile, prefix: str, *, delete: bool, dry_run: bool, by_dir: bool = False
) -> None:
    """Sync a local file/dir up to PROFILE's bucket under PREFIX."""
    if src.is_file():
        files, base = [src], src.parent
    elif src.is_dir():
        files = sorted({f for pat in patterns for f in src.glob(pat) if f.is_file()})
        base = src
    else:
        typer.echo(f"No such file or directory: {src}", err=True)
        raise typer.Exit(1)
    if delete and not files:
        refuse_empty_delete_source(str(src))

    prefix = norm_prefix(prefix)
    with aws_session(profile) as (_s, client, bucket):
        remote = remote_objects(client, bucket, prefix)
        plan = plan_sync_up(files, base, prefix, remote, delete=delete, fetch=_s3_fetcher(client, bucket))
        _render_sync_plan(plan, by_dir=by_dir)
        counts = Counter(a for _, a, _ in plan)
        print("\n  " + "  ".join(f"{a}={counts[a]}" for a in SYNC_ACTIONS))
        if dry_run:
            return
        for key, action, local in plan:
            if action in ("add", "update"):
                print(f"  -> upload {key}")
                client.upload_file(str(local), bucket, key)
            elif action == "delete":
                print(f"  -> delete {key}")
                client.delete_object(Bucket=bucket, Key=key)


def sync_down(profile: Profile, prefix: str, dest: Path, *, delete: bool, dry_run: bool) -> None:
    """Sync PROFILE's bucket PREFIX down to local DEST directory."""
    cwd = Path.cwd()
    if delete and (dest.resolve() == cwd or dest.resolve() in cwd.parents):
        typer.echo(f"--delete into {dest} would prune the working directory or a parent of it; refusing.", err=True)
        raise typer.Exit(1)
    prefix = norm_prefix(prefix)
    with aws_session(profile) as (_s, client, bucket):
        remote = remote_objects(client, bucket, prefix)
        wanted: set[Path] = set()
        for key, obj in sorted(remote.items()):
            rel = key[len(prefix) :]
            if not rel or key.endswith("/"):  # the prefix placeholder, or a zero-byte dir marker
                continue
            # Collapse '..' so the path matches what rglob reports in the --delete pass.
            target = Path(os.path.normpath(dest / rel))
            if not target.resolve().is_relative_to(dest.resolve()):
                raise ValueError(f"S3 key {key!r} would write outside {dest}")
            wanted.add(target)
            if _differs(target, obj, _s3_fetcher(client, bucket)):
                print(f"  download {key} -> {target}")
                if not dry_run:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    client.download_file(bucket, key, str(target))
            else:
                print(f"  skip     {key}")
        if delete and not wanted:
            refuse_empty_delete_source(f"{profile.value}:{prefix}")
        if delete and dest.is_dir():
            for f in Path(os.path.normpath(dest)).rglob("*"):
                if f.is_file() and f not in wanted:
                    print(f"  delete   {f}")
                    if not dry_run:
                        f.unlink()


def sync_across(src: Profile, src_prefix: str, dst: Profile, dst_prefix: str, *, delete: bool, dry_run: bool) -> None:
    """Sync one bucket prefix to another.

    Within one bucket each object is a server-side copy. Across buckets it is staged
    through a temp file, since the two profiles have separate credentials.
    """
    import tempfile

    src_prefix, dst_prefix = norm_prefix(src_prefix), norm_prefix(dst_prefix)
    with aws_session(src) as (_s, src_client, src_bucket):
        src_objs = remote_objects(src_client, src_bucket, src_prefix)
        with aws_session(dst) as (_s2, dst_client, dst_bucket):
            same_bucket = src_bucket == dst_bucket
            if same_bucket and (dst_prefix.startswith(src_prefix) or src_prefix.startswith(dst_prefix)):
                typer.echo(f"{src_prefix!r} and {dst_prefix!r} overlap in one bucket.", err=True)
                raise typer.Exit(1)
            dst_objs = remote_objects(dst_client, dst_bucket, dst_prefix)
            wanted: set[str] = set()
            for key, obj in sorted(src_objs.items()):
                rel = key[len(src_prefix) :]
                if not rel or key.endswith("/"):  # the prefix placeholder, or a zero-byte dir marker
                    continue
                dst_key = dst_prefix + rel
                wanted.add(dst_key)
                existing = dst_objs.get(dst_key)
                if existing and existing["Size"] == obj["Size"] and existing["ETag"] == obj["ETag"]:
                    print(f"  skip   {dst_key}")
                    continue
                print(f"  copy   {key} -> {dst_key}")
                if dry_run:
                    continue
                if same_bucket:
                    dst_client.copy({"Bucket": src_bucket, "Key": key}, dst_bucket, dst_key)
                else:
                    with tempfile.NamedTemporaryFile() as tmp:
                        src_client.download_file(src_bucket, key, tmp.name)
                        dst_client.upload_file(tmp.name, dst_bucket, dst_key)
            if delete and not wanted:
                refuse_empty_delete_source(f"{src.value}:{src_prefix}")
            if delete:
                for key in sorted(set(dst_objs) - wanted):
                    print(f"  delete {key}")
                    if not dry_run:
                        dst_client.delete_object(Bucket=dst_bucket, Key=key)


def sync(
    source: str,
    dest: str,
    *,
    patterns: list[str] = ("**/*",),
    delete: bool = False,
    dry_run: bool = True,
    by_dir: bool = False,
) -> None:
    """Sync SOURCE to DEST, each a local path or '<profile>:<prefix>'. At least one must be S3."""
    src_profile, src_loc = parse_location(source)
    dst_profile, dst_loc = parse_location(dest)

    print(f"{'[DRY RUN] ' if dry_run else ''}{source} -> {dest}")
    if src_profile is None and dst_profile is None:
        typer.echo("At least one of SOURCE/DEST must be a '<profile>:<prefix>' S3 location.", err=True)
        raise typer.Exit(1)
    if delete and dst_profile is not None and not norm_prefix(dst_loc):
        typer.echo(f"--delete needs a prefix on the destination; {dest!r} is the whole bucket.", err=True)
        raise typer.Exit(1)
    if by_dir and src_profile is not None:
        typer.echo("--by-dir applies to local->bucket uploads only; ignoring for this direction.", err=True)
    if src_profile is None:
        sync_up(Path(src_loc), list(patterns), dst_profile, dst_loc, delete=delete, dry_run=dry_run, by_dir=by_dir)
    elif dst_profile is None:
        sync_down(src_profile, src_loc, Path(dst_loc), delete=delete, dry_run=dry_run)
    else:
        sync_across(src_profile, src_loc, dst_profile, dst_loc, delete=delete, dry_run=dry_run)
    print("\n(Dry run — nothing changed.)" if dry_run else "\nDone.")


# Upload target names the source CLIs accept -> etl profile.
UPLOAD_TARGETS = {"local": Profile.local, "development": Profile.dev, "production": Profile.prod}


def upload_archive(
    target: Optional[str],
    data_dir: Path,
    prefix: str,
    backup_root: Path,
    *,
    delete: bool = False,
    dry_run: bool = True,
) -> None:
    """Back up PREFIX in TARGET's bucket, then sync the local archive DATA_DIR up to it.

    TARGET is a key of UPLOAD_TARGETS or 'both' (development and production). The remote
    prefix is first downloaded to BACKUP_ROOT/remote_backup_<target>_<timestamp>/ (not for
    local), and the upload aborts if that fails. DELETE also removes remote files that are
    missing locally.
    """
    from datetime import datetime

    valid = [*UPLOAD_TARGETS, "both"]
    if target not in valid:
        if target is not None:
            typer.echo(f"Error: unknown target '{target}'.", err=True)
        typer.echo(f"Valid targets: {', '.join(valid)}", err=True)
        typer.echo(f"  etl profiles: { {k: v.value for k, v in UPLOAD_TARGETS.items()} }", err=True)
        raise typer.Exit(1)
    if not data_dir.exists():
        typer.echo(f"Error: data directory not found: {data_dir}", err=True)
        raise typer.Exit(1)

    names = ["development", "production"] if target == "both" else [target]
    timestamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    for name in names:
        profile = UPLOAD_TARGETS[name]
        remote = f"{profile.value}:{prefix}"
        print(f"\n{'=' * 60}")
        print(f"Target: {name} ({remote})")

        if profile != Profile.local:
            backup_dir = backup_root / f"remote_backup_{name}_{timestamp}"
            if dry_run:
                print(f"  Dry run: would back up {remote} -> {backup_dir}/")
            else:
                print(f"  Backing up {remote} -> {backup_dir}/")
                sync(remote, f"{backup_dir}/", dry_run=False)

        sync(f"{data_dir}/", remote, delete=delete, dry_run=dry_run)


def upload_command(prefix: str, data_dir: Path, backup_root: Path):
    """Build the `upload` command shared by the source CLIs; register it with `app.command("upload")(...)`."""

    def upload(
        target: Optional[str] = typer.Argument(None, help="'local', 'development', 'production', or 'both'."),
        data_dir: Path = data_dir,
        delete: bool = typer.Option(False, help="Also delete remote files that are missing locally."),
        dry_run: bool = True,
    ):
        upload_archive(target, data_dir, prefix, backup_root, delete=delete, dry_run=dry_run)

    upload.__doc__ = f"""Back up the remote {prefix} prefix, then sync DATA_DIR to it.

    The backup lands in {backup_root}/remote_backup_TARGET_TIMESTAMP/ (skipped for local).
    Only new or changed files upload; pass --delete to also remove remote files missing locally.
    Defaults to dry-run; pass --no-dry-run to apply.
    """
    return upload
