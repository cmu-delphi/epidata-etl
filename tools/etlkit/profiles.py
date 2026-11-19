"""Profiles: one name selects both the Postgres target and the S3 bucket/AWS creds.

       profile   PG env prefix    AWS profile               S3 bucket
         local   LOCAL_*          (minio)                   localdev
           dev   DEV_*            delphi-etl-development    delphi-source-stash-test
          prod   PROD_*           delphi-etl-production     delphi-data-ops-s3-production
  experimental   EXPERIMENTAL_*   delphi-etl-experimental   delphi-forecasting-s3-development

Each PG profile reads HOST, USER, PASSWORD, DATABASE, and optionally PORT (5432).
The epi data is in the data_ops database on dev and prod.
Unset LOCAL_* vars fall back to the local compose stack (127.0.0.1:5433,
postgres/postgres, database postgres).
"""

import contextlib
import os
import subprocess
from enum import Enum

import typer


class Profile(str, Enum):
    local = "local"
    dev = "dev"
    prod = "prod"
    experimental = "experimental"


PROFILE_PREFIXES: dict[Profile, str] = {
    Profile.local: "LOCAL",
    Profile.dev: "DEV",
    Profile.prod: "PROD",
    Profile.experimental: "EXPERIMENTAL",
}

PROFILE_OPTION = typer.Option(
    Profile.local,
    "--profile",
    help="Profile (local | dev | prod | experimental).",
)

# The data Postgres from docker-compose.override.yml.
LOCAL_PG_DEFAULTS = {
    "HOST": "127.0.0.1",
    "PORT": "5433",
    "USER": "postgres",
    "PASSWORD": "postgres",
    "DATABASE": "postgres",
}


def get_creds(profile: Profile) -> dict:
    prefix = PROFILE_PREFIXES[profile]
    defaults = LOCAL_PG_DEFAULTS if profile == Profile.local else {}

    def env(key: str) -> str | None:
        return os.environ.get(f"{prefix}_{key}") or defaults.get(key)

    missing = [f"{prefix}_{k}" for k in ("HOST", "USER", "PASSWORD", "DATABASE") if not env(k)]
    if missing:
        typer.echo(
            f"Missing env vars for profile '{profile.value}' (load them via direnv): {', '.join(missing)}", err=True
        )
        raise typer.Exit(1)
    return {
        "host": env("HOST"),
        "user": env("USER"),
        "password": env("PASSWORD"),
        "port": int(env("PORT") or 5432),
        "database": env("DATABASE"),
    }


def git_user_name() -> str | None:
    """The operator's git user.name, which identifies them in versioning.table_operations."""
    result = subprocess.run(["git", "config", "user.name"], capture_output=True, text=True, check=False)
    return result.stdout.strip() or None


def get_conn(profile: Profile = Profile.local, dbname: str | None = None):
    import psycopg

    creds = get_creds(profile)
    conn = psycopg.connect(
        host=creds["host"],
        port=creds["port"],
        user=creds["user"],
        password=creds["password"],
        dbname=dbname or creds["database"],
        connect_timeout=5,
        keepalives=1,
        keepalives_idle=60,
        keepalives_interval=15,
        keepalives_count=4,
    )
    # Collect server NOTICE/WARNING messages in conn.notices (see output.print_query_result).
    conn.notices = []
    conn.add_notice_handler(lambda d: conn.notices.append(f"{d.severity}:  {d.message_primary}"))
    return conn


# Profile -> (aws credentials profile name, S3 bucket).
# aws_profile=None means "use default IAM creds" (after clearing AWS_* env vars);
# local goes to minio (see aws_session).
PROFILE_AWS: dict[Profile, tuple[str | None, str]] = {
    Profile.local: (None, "localdev"),
    Profile.dev: ("delphi-etl-development", "delphi-source-stash-test"),
    Profile.prod: ("delphi-etl-production", "delphi-data-ops-s3-production"),
    # The experimental Astro deployment reads the forecasting bucket.
    Profile.experimental: ("delphi-etl-experimental", "delphi-forecasting-s3-development"),
}

# AWS_* env vars that .envrc / direnv tend to inject; we clear them for dev/prod so boto3
# falls back to the default IAM creds in ~/.aws/credentials.
AWS_ENV_VARS_TO_CLEAR = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_S3",
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
)

# Local minio creds — match docker-compose.override.yml.
LOCAL_MINIO_ENDPOINT = "http://localhost:9000"
LOCAL_MINIO_KEY = "localdev"
LOCAL_MINIO_SECRET = "localdev4321!"


@contextlib.contextmanager
def aws_session(profile: Profile):
    """Yield (boto3.Session, s3_client, bucket) for PROFILE.

    For non-local profiles, AWS_* env vars are cleared so boto3 reads ~/.aws/credentials.
    For local, the s3 client is wired against minio (endpoint + creds).
    The Session is yielded too for callers that need raw credentials (e.g. polars storage_options).
    """
    import boto3

    aws_profile, bucket = PROFILE_AWS[profile]
    env_backup: dict[str, str | None] = {}
    if profile != Profile.local:
        env_backup = {k: os.environ.pop(k, None) for k in AWS_ENV_VARS_TO_CLEAR}
    try:
        session = boto3.Session(profile_name=aws_profile) if aws_profile else boto3.Session()
        if profile == Profile.local:
            client = session.client(
                "s3",
                endpoint_url=LOCAL_MINIO_ENDPOINT,
                aws_access_key_id=LOCAL_MINIO_KEY,
                aws_secret_access_key=LOCAL_MINIO_SECRET,
            )
        else:
            client = session.client("s3")
        yield session, client, bucket
    finally:
        for k, v in env_backup.items():
            if v is not None:
                os.environ[k] = v
