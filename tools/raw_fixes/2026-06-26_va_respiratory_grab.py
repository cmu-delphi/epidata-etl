# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "boto3",
#     "pendulum",
#     "requests",
#     "typer",
# ]
# ///

"""VHA Respiratory Archive CLI.

Historical: a one-time workflow, kept for reference; see tools/raw_fixes/README.md.

This script allows developers and operators to scrape and download historical
VHA Respiratory CSV files directly from the VHA Access to Care website and archive them to S3.
"""

import gzip
import hashlib
import os

import boto3
import pendulum
import requests
import typer
from botocore.exceptions import ClientError

app = typer.Typer(help="VHA Respiratory Archive CLI to download historical data and upload to S3.")

# website info
VA_HTTP_URL = "https://www.accesstocare.va.gov"
USER_AGENT = "Mozilla/5.0 (Windows; U; Windows NT 5.1; en-US; rv:1.9.0.7) Gecko/2009021910 Firefox/3.0.7"

RAW_FILE_TYPE_MAPPING = {"cases": "SeasonalReviewCases", "vaccines": "SeasonalReviewVaccines"}
# Each data type is its own pipeline, with its own S3 prefix.
PIPELINE_IDS = {"cases": "vha_respiratory_cases", "vaccines": "vha_respiratory_vaccinations"}
TIMESTAMP_FORMAT = "YYYYMMDDTHHmmss"


@app.command()
def grab(
    start_date: str = typer.Option("2025-01-01", help="Start date of lookback window (YYYY-MM-DD)."),
    end_date: str = typer.Option(None, help="End date of lookback window (YYYY-MM-DD). Defaults to today."),
    bucket: str = typer.Option(None, help="S3 bucket name. Defaults to $AWS_S3_BUCKET or 'localdev' if unset."),
    endpoint_url: str = typer.Option(
        None, help="Custom S3 endpoint URL (useful for local development with LocalStack)."
    ),
    aws_profile: str = typer.Option(None, help="AWS profile name."),
):
    """Scrape the VHA website for a date range, download existing files, and upload them to S3 if changed."""
    # Parse dates
    start = pendulum.parse(start_date)
    end = pendulum.parse(end_date) if end_date else pendulum.today("UTC")

    # Determine bucket
    s3_bucket = bucket or os.getenv("AWS_S3_BUCKET") or "localdev"

    # Setup boto3 session & S3 client
    session = boto3.Session(profile_name=aws_profile)
    s3_client = session.client(
        "s3", endpoint_url=endpoint_url or os.getenv("AWS_ENDPOINT_URL_S3") or os.getenv("AWS_ENDPOINT_URL")
    )

    typer.echo(f"Scanning dates from {start.format('YYYY-MM-DD')} to {end.format('YYYY-MM-DD')}...")
    typer.echo(f"Target S3 Bucket: {s3_bucket}")

    current = start
    while current <= end:
        ref_date_str = current.format("YYYY-MM-DD")
        source_date_key = current.format("YYYYMMDD")

        for data_type, raw_file_suffix in RAW_FILE_TYPE_MAPPING.items():
            va_filename = f"{ref_date_str}_{raw_file_suffix}.csv"
            url = f"{VA_HTTP_URL}/DataFileDownloads?container=seasonal-review&filePath={va_filename}"

            typer.echo(f"Checking {va_filename} on website...")

            # 1. Do HEAD request to check if file exists
            try:
                head_resp = requests.head(url, headers={"User-Agent": USER_AGENT}, timeout=10, allow_redirects=True)
                if head_resp.status_code != 200:
                    continue
                content_type = head_resp.headers.get("Content-Type", "")
                if "csv" not in content_type and "octet-stream" not in content_type:
                    continue
            except Exception as e:
                typer.echo(f"  HEAD request failed for {va_filename}: {e}", err=True)
                continue

            # 2. File exists, download it
            typer.echo(f"  Found file! Downloading {va_filename}...")
            try:
                get_resp = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=30)
                get_resp.raise_for_status()
            except Exception as e:
                typer.echo(f"  Download failed for {va_filename}: {e}", err=True)
                continue

            # 3. Compress to gzip with mtime=0 and set byte 9 to 255 (project exact hashing)
            gzipped_data = bytearray(gzip.compress(get_resp.content, mtime=0))
            gzipped_data[9] = 255
            current_hash = hashlib.md5(gzipped_data).hexdigest()

            # 4. Check if S3 already has a file with this hash. Keys are
            # {pipeline_id}/{upload date}/{reference date}_{stamp}.csv.gz, so one reference
            # date's uploads spread across folders: list the prefix and filter on the filename.
            try:
                paginator = s3_client.get_paginator("list_objects_v2")
                matching = [
                    obj
                    for page in paginator.paginate(Bucket=s3_bucket, Prefix=f"{PIPELINE_IDS[data_type]}/")
                    for obj in page.get("Contents", [])
                    if obj["Key"].rsplit("/", 1)[-1].startswith(f"{source_date_key}_")
                ]
                already_exists = False
                if matching:
                    # The stamp orders uploads; the filename tail sorts by it.
                    sorted_contents = sorted(matching, key=lambda x: x["Key"].rsplit("/", 1)[-1], reverse=True)
                    latest_key = sorted_contents[0]["Key"]

                    # ETag fast path (strip quotes)
                    etag = sorted_contents[0].get("ETag", "").strip('"')
                    if etag == current_hash:
                        already_exists = True
                    else:
                        # MD5 slow path fallback: download and check hash
                        try:
                            s3_obj = s3_client.get_object(Bucket=s3_bucket, Key=latest_key)
                            s3_content = s3_obj["Body"].read()
                            s3_hash = hashlib.md5(s3_content).hexdigest()
                            if s3_hash == current_hash:
                                already_exists = True
                        except Exception as e:
                            typer.echo(f"  Error reading {latest_key} from S3: {e}", err=True)

                if already_exists:
                    typer.echo(f"  Content unchanged in S3 for {ref_date_str} ({data_type}) — skipping upload")
                    continue
            except ClientError as e:
                typer.echo(f"  Error querying S3: {e}", err=True)

            # 5. Upload to S3
            timestamp_str = pendulum.now("UTC").format(TIMESTAMP_FORMAT)
            s3_key = f"{PIPELINE_IDS[data_type]}/{timestamp_str[:8]}/{source_date_key}_{timestamp_str}.csv.gz"
            typer.echo(f"  Uploading new/changed file to S3: {s3_key}...")
            try:
                s3_client.put_object(Bucket=s3_bucket, Key=s3_key, Body=bytes(gzipped_data))
                typer.echo("Uploaded successfully!")
            except Exception as e:
                typer.echo(f"Upload failed: {e}", err=True)

        current = current.add(days=1)


if __name__ == "__main__":
    app()
