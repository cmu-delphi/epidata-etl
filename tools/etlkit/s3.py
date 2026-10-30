"""`etl s3`: S3 commands against the profile's bucket (see profiles.PROFILE_AWS)."""

import contextlib
import csv
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

import typer
from tools.etlkit import s3_sync
from tools.etlkit.profiles import (
    LOCAL_MINIO_ENDPOINT,
    LOCAL_MINIO_KEY,
    LOCAL_MINIO_SECRET,
    PROFILE_AWS,
    PROFILE_OPTION,
    Profile,
    aws_session,
)
from tools.etlkit.s3_sync import local_md5, parse_location, remote_objects

app = typer.Typer(help="S3: list, read, transfer, sync, apply manifests.", no_args_is_help=True)


@app.command()
def ls(
    pattern: str = typer.Argument("", help="Key prefix, or a glob if it contains *?[ (e.g. 'nssp/*/*')."),
    profile: Profile = PROFILE_OPTION,
    long: bool = typer.Option(False, "--long", "-l", help="Also show last-modified time and size."),
):
    """List keys in the profile's bucket under a prefix or matching a glob."""
    import fnmatch

    is_glob = any(c in pattern for c in "*?[")
    literal_prefix = re.split(r"[*?\[]", pattern, maxsplit=1)[0] if is_glob else pattern
    with aws_session(profile) as (_session, client, bucket):
        aws_profile, _ = PROFILE_AWS[profile]
        label = f"[aws:{aws_profile}] " if aws_profile else ""
        print(f"{label}Listing s3://{bucket}/{pattern}", file=sys.stderr)
        total = 0
        for key, obj in remote_objects(client, bucket, literal_prefix).items():
            if is_glob and not fnmatch.fnmatch(key, pattern):
                continue
            if long:
                print(f"{obj['LastModified'].strftime('%Y-%m-%d %H:%M')}  {obj['Size']:>14,}  {key}")
            else:
                print(key)
            total += 1
        print(f"\n{total} key(s).", file=sys.stderr)


def _read(scan, uri: str, storage_options: dict, schema_only: bool):
    """The schema from the file's metadata, or the whole file as a DataFrame."""
    lf = scan(uri, storage_options=storage_options)
    return lf.collect_schema() if schema_only else lf.collect()


@app.command()
def cat(
    key: str = typer.Argument(..., help="S3 key (or full s3:// URI). Parquet/CSV/CSV.gz dispatched by extension."),
    profile: Profile = PROFILE_OPTION,
    schema: bool = typer.Option(False, "--schema", help="Print schema only."),
):
    """Read a CSV/CSV.gz/Parquet from the profile's S3 bucket via polars."""
    import polars as pl

    _, bucket = PROFILE_AWS[profile]
    uri = key if key.startswith("s3://") else f"s3://{bucket}/{key}"

    lower = uri.lower()
    if lower.endswith(".parquet"):
        scan = pl.scan_parquet
    elif lower.endswith(".csv") or lower.endswith(".csv.gz"):
        # Eager read_csv falls back to fsspec for cloud URIs; scan_csv reads
        # cloud storage natively via object_store, matching scan_parquet.
        scan = pl.scan_csv
    else:
        typer.echo(f"Unsupported extension for {uri}", err=True)
        raise typer.Exit(1)

    if profile == Profile.local:
        storage_options = {
            "endpoint_url": LOCAL_MINIO_ENDPOINT,
            "aws_access_key_id": LOCAL_MINIO_KEY,
            "aws_secret_access_key": LOCAL_MINIO_SECRET,
            "aws_allow_http": "true",
        }
        result = _read(scan, uri, storage_options, schema)
    else:
        # The read must happen inside aws_session: it clears AWS_ENDPOINT_URL
        # (local minio) from the env, which object_store would otherwise pick up.
        with aws_session(profile) as (session, _client, _bucket):
            creds = session.get_credentials().get_frozen_credentials()
            storage_options = {
                "aws_access_key_id": creds.access_key,
                "aws_secret_access_key": creds.secret_key,
                "aws_region": session.region_name or "us-east-1",
            }
            if creds.token:
                storage_options["aws_session_token"] = creds.token
            result = _read(scan, uri, storage_options, schema)
    print(result)


@app.command()
def get(
    key: str = typer.Argument(..., help="S3 key (under the profile's bucket)."),
    local_path: Path = typer.Argument(..., help="Local destination file."),
    profile: Profile = PROFILE_OPTION,
):
    """Download S3_KEY from the profile's bucket to LOCAL_PATH."""
    with aws_session(profile) as (_session, s3, bucket):
        s3.download_file(bucket, key, str(local_path))
        print(f"Downloaded s3://{bucket}/{key} -> {local_path}")


@app.command()
def put(
    local_path: Path = typer.Argument(..., help="Local source file."),
    key: str = typer.Argument(..., help="S3 key (under the profile's bucket)."),
    profile: Profile = PROFILE_OPTION,
):
    """Upload LOCAL_PATH to S3_KEY in the profile's bucket."""
    with aws_session(profile) as (_session, s3, bucket):
        s3.upload_file(str(local_path), bucket, key)
        print(f"Uploaded {local_path} -> s3://{bucket}/{key}")


@app.command()
def sync(
    source: str = typer.Argument(..., help="Local path or '<profile>:<prefix>' (e.g. prod:geomap/)."),
    dest: str = typer.Argument(..., help="Local path or '<profile>:<prefix>'."),
    pattern: list[str] = typer.Option(
        ["**/*"],
        "--pattern",
        help="Glob(s) applied when SOURCE is a local dir; repeat the flag. Recursive by default ('**/*').",
    ),
    delete: bool = typer.Option(False, help="Delete destination entries with no source counterpart (rsync --delete)."),
    by_dir: bool = typer.Option(
        False,
        "--by-dir",
        help="Group the plan by directory, tagging each file add/update/skip/delete (local->bucket uploads only).",
    ),
    dry_run: bool = typer.Option(True, help="Plan only. Pass --no-dry-run to apply."),
):
    """Sync files between a local directory and/or profile buckets.

    Each of SOURCE and DEST is either a local path or '<profile>:<prefix>'.
    Transfers only changed objects (size + md5/ETag; for .gz keys with a size match
    but ETag mismatch, the decompressed content is compared); --delete prunes extras.
    --by-dir regroups an upload plan per directory so you can see, per snapshot
    date, exactly what is added/updated/skipped/deleted. Defaults to a dry run;
    pass --no-dry-run to apply.
    """
    s3_sync.sync(source, dest, patterns=pattern, delete=delete, dry_run=dry_run, by_dir=by_dir)


def _strip_delphi_ts(key: str) -> str:
    """Drop the _YYYYMMDDTHHMMSS pull timestamp so parallel pulls of one day compare equal."""
    return re.sub(r"_\d{8}T\d{6}", "", key)


@app.command()
def drift(
    prefix: str = typer.Option("", help="Restrict to one source prefix (e.g. nhsn)."),
    show_keys: bool = typer.Option(False, help="Also print the one-sided keys per prefix."),
):
    """Per-source table of dev vs prod raw keys.

    same_day_pairs counts one-sided keys that differ only by pull timestamp,
    i.e. both environments pulled the same day independently.
    """
    with aws_session(Profile.dev) as (_s, client, bucket):
        dev = set(remote_objects(client, bucket, prefix))
    with aws_session(Profile.prod) as (_s, client, bucket):
        prod = set(remote_objects(client, bucket, prefix))

    by_prefix: dict[str, tuple[set[str], set[str]]] = defaultdict(lambda: (set(), set()))
    for k in dev:
        by_prefix[k.split("/", 1)[0]][0].add(k)
    for k in prod:
        by_prefix[k.split("/", 1)[0]][1].add(k)

    header = ("prefix", "common", "dev_only", "prod_only", "same_day_pairs")
    rows, one_sided = [], []
    for pre, (d, p) in sorted(by_prefix.items()):
        dev_only, prod_only = d - p, p - d
        pairs = len({_strip_delphi_ts(k) for k in dev_only} & {_strip_delphi_ts(k) for k in prod_only})
        rows.append((pre, *(f"{n:,}" for n in (len(d & p), len(dev_only), len(prod_only), pairs))))
        one_sided += [("dev-only ", k) for k in sorted(dev_only)] + [("prod-only", k) for k in sorted(prod_only)]

    # Markdown table padded to column width; prefix left-aligned, counts right-aligned.
    widths = [max(len(r[i]) for r in [header, *rows]) for i in range(len(header))]

    def fmt(cells):
        return (
            "| "
            + " | ".join(c.ljust(w) if i == 0 else c.rjust(w) for i, (c, w) in enumerate(zip(cells, widths)))
            + " |"
        )

    print(fmt(header))
    print("| " + " | ".join("-" * w if i == 0 else "-" * (w - 1) + ":" for i, w in enumerate(widths)) + " |")
    for r in rows:
        print(fmt(r))
    if show_keys and one_sided:
        print()
        for side, k in one_sided:
            print(f"{side}  {k}")


# Raw-file manifests: renames and deletes recorded as a CSV in tools/raw_fixes/
# (action, key, new_key, size, md5, reason) and applied to a bucket or a local
# mirror. See docs/REPORT_TIME.md, "Fixing raw file timestamps".
def _listing_prefix(key: str) -> str:
    """The first path segment as a listing prefix; a top-level key is its own prefix."""
    head, sep, _ = key.partition("/")
    return head + sep


class _LocalStore:
    """A local directory laid out like the bucket (e.g. _local/prod_bucket_mirror)."""

    def __init__(self, root: Path):
        self.root = root

    def stat(self, keys: set[str]) -> dict[str, tuple[int, str]]:
        """{key: (size, md5)} for the KEYS that exist."""
        return {k: (p.stat().st_size, local_md5(p)) for k in keys if (p := self.root / k).is_file()}

    def rename(self, key: str, new_key: str) -> None:
        (self.root / new_key).parent.mkdir(parents=True, exist_ok=True)
        (self.root / key).rename(self.root / new_key)

    def delete(self, key: str) -> None:
        (self.root / key).unlink()


class _S3Store:
    """A profile's bucket. A rename is a server-side copy followed by a delete."""

    def __init__(self, client, bucket: str):
        self.client, self.bucket = client, bucket

    def stat(self, keys: set[str]) -> dict[str, tuple[int, str]]:
        """{key: (size, ETag)} for the KEYS that exist. Multipart ETags contain a '-'."""
        out = {}
        for prefix in sorted({_listing_prefix(k) for k in keys}):
            for key, obj in remote_objects(self.client, self.bucket, prefix).items():
                if key in keys:
                    out[key] = (obj["Size"], obj["ETag"].strip('"'))
        return out

    def rename(self, key: str, new_key: str) -> None:
        self.client.copy({"Bucket": self.bucket, "Key": key}, self.bucket, new_key)
        self.client.delete_object(Bucket=self.bucket, Key=key)

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=key)


def _matches(found: tuple[int, str] | None, size: int, md5: str) -> bool:
    """True when FOUND is the object the manifest row describes. A multipart ETag is not an md5, so it never matches."""
    return found is not None and found[0] == size and found[1] == md5


def _plan_manifest(
    rows: list[dict], found: dict[str, tuple[int, str]], *, allow_missing: bool
) -> list[tuple[str, dict]]:
    """Classify each row as do, done, missing or error. Done rows make a rerun safe."""
    plan = []
    for row in rows:
        size, md5 = int(row["size"]), row["md5"]
        src, dst = found.get(row["key"]), found.get(row["new_key"]) if row["new_key"] else None
        if row["action"] not in ("rename", "delete"):
            status = "error: unknown action"
        elif src is not None and "-" in src[1]:
            status = "error: multipart ETag can't confirm the md5"
        elif src is not None and not _matches(src, size, md5):
            status = "error: object changed since the manifest was written"
        elif row["action"] == "delete":
            status = "do" if src else "done"
        elif src and dst:
            status = "error: both key and new_key exist"
        elif src:
            status = "do"
        elif _matches(dst, size, md5):
            status = "done"
        elif dst:
            status = "error: new_key exists with other content"
        else:
            status = "missing" if allow_missing else "error: key not found"
        plan.append((status, row))
    return plan


@app.command()
def apply_manifest(
    manifest: Path = typer.Argument(..., help="Manifest CSV, e.g. tools/raw_fixes/2026-10-13_nhsn_stamps.csv."),
    target: str = typer.Argument(..., help="Local bucket root (e.g. _local/prod_bucket_mirror) or '<profile>:'."),
    allow_missing: bool = typer.Option(False, help="Skip rows whose key isn't at TARGET, e.g. in a partial mirror."),
    dry_run: bool = typer.Option(True, help="Plan only. Pass --no-dry-run to apply."),
):
    """Apply a raw-file manifest of renames and deletes to a bucket or a local mirror.

    Every row is checked before anything changes. A key must still have the size and
    md5 the manifest recorded, so the change only touches the files the generator
    looked at. Rows already applied count as done, so a rerun is safe.
    """
    with open(manifest, newline="") as fh:
        rows = list(csv.DictReader(fh))
    profile, loc = parse_location(target)

    with contextlib.ExitStack() as stack:
        if profile is None:
            store = _LocalStore(Path(loc))
        else:
            _s, client, bucket = stack.enter_context(aws_session(profile))
            store = _S3Store(client, bucket)
        found = store.stat({r["key"] for r in rows} | {r["new_key"] for r in rows if r["new_key"]})
        plan = _plan_manifest(rows, found, allow_missing=allow_missing)

        for status, row in plan:
            arrow = f" -> {row['new_key']}" if row["new_key"] else ""
            print(f"  {status:8} {row['action']:6} {row['key']}{arrow}")
        counts = Counter(s.split(":")[0] for s, _ in plan)
        print("\n  " + "  ".join(f"{s}={counts[s]}" for s in ("do", "done", "missing", "error")))
        if counts["error"]:
            typer.echo("Errors found; nothing changed.", err=True)
            raise typer.Exit(1)
        if dry_run:
            print("\n(Dry run — nothing changed.)")
            return
        for status, row in plan:
            if status != "do":
                continue
            if row["action"] == "rename":
                store.rename(row["key"], row["new_key"])
            else:
                store.delete(row["key"])
        print(f"\nApplied {counts['do']} change(s).")
