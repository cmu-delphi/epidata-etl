"""Pipeline (asset-consumer) tasks for delphi_vha_respiratory."""

import re
from datetime import datetime
from pathlib import Path

import pendulum
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_vha_respiratory.utils.constants as CONST
from dags.common.asset.utils.helper_functions import S3FileMetadata, get_s3_all_files_metadata
from dags.common.core.queue_ts import nominal_ts_from_key, queue_ts_from_key
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.helper_functions import get_asset_metadata, print_asset_metadata, resolve_config_bundle

_SQL_DIR = Path("include/sql/vha_respiratory")
_COMMON_SQL_DIR = Path("include/sql/common")


def resolve_run_config(source: str, context: dict) -> dict:
    """Asset-event metadata plus this run's dates and temp-table names, for either pipeline.

    Keys are vha_respiratory_{source}/{upload date}/{reference date}_{stamp}.csv.gz, so the reference date
    arrives in the event's `metadata` field.
    """
    asset = CONST.ASSETS[source]
    triggering_asset_events = context["triggering_asset_events"]
    # Zero events means the DAG was triggered without an asset event (e.g. a manual/direct
    # trigger). There's nothing to process, and print/get would index an empty list.
    if len(triggering_asset_events[asset]) == 0:
        raise AirflowSkipException("No triggering asset events (manual trigger?); nothing to process.")
    print_asset_metadata(triggering_asset_events, asset)
    asset_metadata = get_asset_metadata(triggering_asset_events, asset)

    # The asset DAG's emit task carries outlets=[asset], so Airflow fires an asset event even on a
    # no-op run that found no changed files (extra={}). That's "nothing new", not an error.
    if not asset_metadata or asset_metadata.get("filename") is None:
        raise AirflowSkipException("Asset event carried no filename (no new data); nothing to process.")

    source_date = asset_metadata.get("metadata")
    if source_date is None:
        raise AirflowFailException("Expected the reference date ('metadata') in asset metadata.")
    time_value = datetime.strptime(source_date, "%Y%m%d").strftime("%Y-%m-%d")
    # Earliest sibling of a merged same-issue event; a single-file event's own reference date.
    window_start_source_date = asset_metadata.get("window_start_source_date", source_date)
    window_start_time_value = datetime.strptime(window_start_source_date, "%Y%m%d").strftime("%Y-%m-%d")
    file_ts = re.search(r"(\d{8}T\d{6})", asset_metadata["filename"]).group(1).lower()

    overwrite_flag = asset_metadata.get("overwrite_flag", False) or CONST.RUNTIME_ENVIRONMENT == "local"
    versioning_config = resolve_config_bundle(GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, asset, context)
    # run_id token makes the suffix unique per run, so replayed events for the same file get
    # isolated tables instead of clobbering each other.
    run_token = re.sub(r"\W+", "", context["run_id"])[-12:]
    # Lowercased because Postgres folds unquoted table names, and the cleanup's LIKE is case-sensitive.
    run_suffix = f"{source_date}_{file_ts}_{run_token}".lower()
    # The run token already makes every name unique within the shared work schema.
    return {
        **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
        "file_ts": file_ts,
        "time_value": time_value,
        "window_start_time_value": window_start_time_value,
        # Versions on the upload stamp, VHA's release (docs/REPORT_TIME.md).
        "report_ts_nominal": nominal_ts_from_key(asset_metadata["filename"]),
        # The same stamp bounds which S3 files this run may read.
        "upload_ts": queue_ts_from_key(asset_metadata["filename"]),
        "normalized_table_name": f"normalized_{run_suffix}",
        "derived_table_name": f"derived_{run_suffix}",
        "rate_input_table_name": f"rate_input_{run_suffix}",
        "long_table_name": f"{CONST.LONG_TABLE_NAME}_{run_suffix}",
        # drop_temp_tables_by_pattern adds the % wildcards itself.
        "temp_table_pattern": run_suffix,
        "overwrite_flag": overwrite_flag,
        "versioning_config": versioning_config,
    }


@task
def create_run_tables(long_table_name: str, rate_input_table_name: str, overwrite: bool, **context):
    """Create this run's long table and the geomapped rate-input table, in one task."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    for table_name, table_overwrite in [(long_table_name, overwrite), (rate_input_table_name, True)]:
        pg_hook.run_template(
            sql=_COMMON_SQL_DIR / "create_and_overwrite_tables.sql",
            params={
                "source": CONST.PIPELINE_ID,
                "table_name": table_name,
                "columns": CONST.LONG_TABLE_COLUMN_TYPES,
                "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
                "overwrite": table_overwrite,
            },
            context=context,
        )


def select_window_files(
    files: list[S3FileMetadata],
    anchor_time_value: str,
    back: int,
    forward: int,
    as_of: str,
    window_start_time_value: str | None = None,
) -> list[S3FileMetadata]:
    """The newest upload per reference date in ``[window_start - back, anchor + forward]`` as of
    ``as_of``, date-ascending.

    Concurrent runs execute in no particular order (only the final versioning write is
    ordered, by upload time), so by the time this run's stage_window executes, S3 may already
    hold a later upload from a run whose own upload is newer. Picking that up would make this run's
    output depend on information from the future relative to its own issue time. ``as_of`` excludes it.
    """
    anchor = pendulum.parse(anchor_time_value)
    window_start = pendulum.parse(window_start_time_value) if window_start_time_value else anchor
    lo, hi = window_start.subtract(days=back).date(), anchor.add(days=forward).date()
    cutoff = pendulum.parse(as_of, tz="UTC")

    latest: dict[str, S3FileMetadata] = {}
    for f in files:
        # f.metadata is the reference date; f.source_date is the upload-date folder.
        if not lo <= pendulum.from_format(f.metadata, "YYYYMMDD").date() <= hi:
            continue
        if f.delphi_ts > cutoff:
            continue
        seen = latest.get(f.metadata)
        if seen is None or f.delphi_ts > seen.delphi_ts:
            latest[f.metadata] = f
    return [latest[key] for key in sorted(latest)]


@task(pool="postgres_pool", retries=3, retry_delay=pendulum.duration(minutes=2))
def stage_window(
    source: str,
    normalized_table_name: str,
    anchor_time_value: str,
    as_of: str,
    window_start_time_value: str | None = None,
    **context,
) -> list[str]:
    """Stage the window of raw files this run derives from, and normalize them into one table.

    Each file loads through a scratch table and is appended to the normalized table with its own
    time_value. The window is per source (WARMUP_DAYS, FORWARD_DAYS).
    """
    if source == CONST.CASES:
        sql, extra = "normalize_cases.sql", {"pathogen_pairs": list(CONST.PATHOGENS.items())}
    elif source == CONST.VACCINATIONS:
        sql, extra = (
            "normalize_vaccines.sql",
            {"vaccine_pairs": list(CONST.VACCINES.items()), "drop_codes": CONST.DROP_STATE_CODES},
        )
    else:
        raise ValueError(f"Unknown VHA source {source!r}.")

    files = get_s3_all_files_metadata(
        GLOBAL_CONST.AWS_CONN_ID,
        GLOBAL_CONST.AWS_S3_BUCKET,
        CONST.S3_PREFIXES[source],
        file_suffix=".csv.gz",
    )
    window = select_window_files(
        files,
        anchor_time_value,
        CONST.WARMUP_DAYS[source],
        CONST.FORWARD_DAYS[source],
        as_of,
        window_start_time_value,
    )
    if not window:
        raise AirflowFailException(
            f"No VHA {source} files in S3 for the window around {anchor_time_value}; "
            "expected at least the triggering file."
        )

    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    scratch = f"{normalized_table_name}_raw"
    pg_hook.run_template(
        sql=_COMMON_SQL_DIR / "create_and_overwrite_tables.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": normalized_table_name,
            "columns": CONST.NORMALIZED_TABLE_COLUMN_TYPES,
            "overwrite": True,
        },
        context=context,
    )
    for f in window:
        pg_hook.write_s3_file_to_postgres(
            aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
            s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
            s3_key=f.filename,
            postgres_table_name=f"{CONST.PIPELINE_ID}.{scratch}",
            schema_types=None,
            mode="drop-create",  # so one scratch table can be reused for every file
        )
        pg_hook.run_template(
            sql=_SQL_DIR / sql,
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": scratch,
                "to_table_name": normalized_table_name,
                "time_value": pendulum.from_format(f.metadata, "YYYYMMDD").to_date_string(),
                "censored_value": CONST.CENSORED_VALUE,
                **extra,
            },
            context=context,
        )
    pg_hook.run(f"DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{scratch};")
    return [f.filename for f in window]


@task
def temporal_derivatives(source: str, from_table_name: str, to_table_name: str, **context):
    """Derive the counts and the deflation-guarded rate input (daily incidence for cases) at source grain."""
    PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID).run_template(
        sql=_SQL_DIR / "temporal_derivatives.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": to_table_name,
            "daily": source == CONST.CASES,
            "rate_suffix": CONST.RATE_SUFFIXES[source],
            "publish_deflated_cumulative": CONST.PUBLISH_DEFLATED_CUMULATIVE,
        },
        context=context,
    )


@task(pool="postgres_pool", retries=3, retry_delay=pendulum.duration(minutes=2))
def vha_geomapping(
    from_table_name: str,
    long_table_name: str,
    from_code: str,
    geos: list[str],
    crosswalk_table_name: str,
    rate_input_table_name: str,
    **context,
):
    """Aggregate counts from ``from_code`` up to each published geo, splitting the two signals.

    Counts sum, and the VHA-enrollee crosswalk makes each facility's split enrollee-weighted. A geo
    that is already the source grain (state for vaccines) passes through as fill_method='source'.
    The rest are geomapped in two passes, because counts and rates need different handling of a
    child (facility or state) with no value:

    1. Cumulative counts: the plain sum of the children, published only when every child has a
       value, so a total is never partial.
    2. Rate input, the count the per-100k rates are computed from: the daily incidence for cases,
       the cumulative for vaccinations. Ave fill gives a missing child the enrollee-weighted average of
       those that reported, so the filled count is
       sum(reported) * enrollees(geo) / enrollees(reported). rate_and_ci.sql later divides by
       enrollees(geo), which leaves sum(reported) / enrollees(reported): the rate over the children
       that reported, with the missing ones dropped from numerator and denominator alike. The
       exception is a geo holding a co-located facility with a child missing: rate_and_ci.sql
       removes the duplicated enrollees from enrollees(geo) but the fill's scale factor keeps
       them, so the rate is approximate there.

    Everything runs in one transaction.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    staging_table_name = f"{from_table_name}_geomap_staging"
    cumulative_staging_table_name = f"{from_table_name}_geomap_cumulative_staging"

    statements = []
    for geo_res in geos:
        if geo_res != from_code:
            geomap_args = dict(
                pg_hook=pg_hook,
                context=context,
                source=CONST.PIPELINE_ID,
                rate_like=False,
                from_table_name=from_table_name,
                from_code=from_code,
                to_code=geo_res,
                data_col="value",
                group_by_cols=["time_value", "signal"],
                crosswalk_table_name=crosswalk_table_name,
                from_geo_col="geo_value",
                return_sql=True,
            )
            statements.append(
                run_geomap(
                    **geomap_args,
                    missing_fill_ave=False,
                    to_table_name=cumulative_staging_table_name,
                    filter_conditions="data_table.signal ~ '_cumulative$'",
                )
            )
            statements.append(
                run_geomap(
                    **geomap_args,
                    missing_fill_ave=True,
                    to_table_name=staging_table_name,
                    filter_conditions="data_table.signal !~ '_cumulative$'",
                )
            )
        statements.append(
            pg_hook.render_sql(
                sql=_SQL_DIR / "extract_geo.sql",
                params={
                    "source": CONST.PIPELINE_ID,
                    "from_table_name": from_table_name,
                    "staging_table_name": staging_table_name,
                    "cumulative_staging_table_name": cumulative_staging_table_name,
                    "long_table_name": long_table_name,
                    "rate_input_table_name": rate_input_table_name,
                    "crosswalk_table_name": crosswalk_table_name,
                    "from_code": from_code,
                    "geo_res": geo_res,
                },
                context=context,
            )
        )

    # The planner underestimates the geo_value/crosswalk overlap and picks a slow nested loop, so
    # force a hash join. statement_timeout turns a runaway bad plan into a normal, retryable task
    # failure instead of an orphaned backend holding a run_queue slot. SET/RESET keeps both scoped
    # to this call, not the shared geomap SQL other pipelines use.
    pg_hook.run(
        "SET enable_nestloop = off;\nSET statement_timeout = '300s';\n"
        + "\n".join(statements)
        + "\nRESET enable_nestloop;\nRESET statement_timeout;"
    )


@task
def rate_and_ci(
    source: str,
    long_table_name: str,
    rate_input_table_name: str,
    crosswalk_table_name: str,
    window_start_time_value: str,
    anchor_time_value: str,
    **context,
):
    """Add the per-100k rates (with Wilson CI) to the long table and trim it to the published days."""
    PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID).run_template(
        sql=_SQL_DIR / "rate_and_ci.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "long_table_name": long_table_name,
            "rate_input_table_name": rate_input_table_name,
            "crosswalk_table_name": crosswalk_table_name,
            "colocated": list(CONST.COLOCATED_FACILITIES),
            "smoothing_window_days": CONST.SMOOTHING_WINDOW_DAYS if source == CONST.CASES else None,
            "smoothing_min_required": CONST.SMOOTHING_MIN_REQUIRED,
            "window_start_time_value": window_start_time_value,
            "anchor_time_value": anchor_time_value,
            "restate_days": CONST.RESTATE_DAYS,
            "forward_days": CONST.FORWARD_DAYS[source],
        },
        context=context,
    )
