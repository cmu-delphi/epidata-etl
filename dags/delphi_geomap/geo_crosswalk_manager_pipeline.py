"""Geocrosswalk Manager DAG.

See https://github.com/cmu-delphi/epidata-etl/wiki/Geomapping-Documentation
for architecture details and instructions on adding new geographic types.


This DAG's main goal is to load crosswalk data into the database.

Notes on running the DAG:
- All runs should be triggered manually.
- Before loading, the DAG builds crosswalk parquets from any raw GeoCorr exports
  found in S3. A file named "geocorr_YYYYMMDD.csv" (or "geocorr_YYYYMMDD.csv.gz")
  under the geomap/ prefix is converted (see
  `dags.common.pipeline.utils.crosswalk_build`) and written back as
  "geomapper_crosswalk_YYYYMMDD.parquet", so dropping a geocorr_* file is all
  that's needed to mint a new crosswalk version. A parquet that already exists
  is not rebuilt (see the rebuild_parquets param). The build also reads
  "geomap/census_regions_divisions.csv" from S3 and the public GitHub/SEER
  tables it needs, which are cached under "geomap/sources/" on first fetch (see
  `crosswalk_sources` and the refresh_source_cache param). After changing build
  logic or an aux input (e.g. census_regions_divisions.csv), run once with rebuild_parquets
  to overwrite the parquets; the reload step then swaps in only the versions
  whose parquet changed.
- So the minimal starting state is a geomap/ prefix holding one
  geocorr_YYYYMMDD.csv[.gz] plus census_regions_divisions.csv: the DAG builds the
  2019/2020 legacy crosswalks (from cached remote data) and the GeoCorr
  crosswalk, then loads all three.
- The GeoCorr export occasionally contains non-UTF8 bytes (a few PR/NM/CO county
  names). No manual `iconv` cleanup is needed — the build reads it lossily.
- On initial run, the DAG will load all crosswalk files from an S3 bucket into
  the database and backdate them to the date in the file name. This initial run
  requires the BACKDATE_CROSSWALK_VERSIONS = True in the DAG (see below).
- On subsequent runs the DAG only loads parquets that are new or whose S3 ETag
  differs from the one recorded in `crosswalk_versions.source_file_etag`. A
  changed version is loaded and aggregated into staging tables, then swapped in
  one transaction, so DAGs that are running keep a valid table throughout. Tables
  are never dropped up front.
- The crosswalk files are expected to be in the format
  "geomapper_crosswalk_YYYYMMDD.parquet" where YYYYMMDD is the version id.
  A pre-built parquet placed directly in S3 is loaded the same way; the GeoCorr
  build step is one optional producer of those parquets.
- We strongly suggest that every indicator DAG pin the crosswalk version ID and
  migrate it mindfully and intentionally. The pinned id resolves to a
  per-version table via `dags.common.pipeline.utils.crosswalk.resolve_crosswalk_table`.
- The existing crosswalk files are assumed to be in `tests/data/full/geomap`.
  Ask a team member if you need the files. They can be loaded into Minio S3 with
  `just load-minio-test-data`.
- Each crosswalk lands in its own table named `crosswalk_YYYYMMDD`. Schema is
  derived from the parquet file at load time, so crosswalks can carry different
  columns/types across versions. Column names are taken from the parquet
  verbatim; producers are responsible for matching the downstream contract
  (e.g. `population`, geo-code columns referenced by geomap SQL).

Notes on crosswalk data:
- These crosswalk files will be updated once a year or so. A statistical developer
  pulls a fresh GeoCorr export (see the build module docstring for the exact
  variable selection), names it "geocorr_YYYYMMDD.csv", and uploads it to the
  geomap/ prefix in S3; the DAG handles the conversion and load. The legacy 2019
  and 2020 crosswalks were produced as pre-built parquets directly.
- We assume that each GeoCorr file appearing in S3 will have been pulled from an
  outside source manually by someone familiar with GIS data.
- Each crosswalk file is ~84k rows, ~16 columns, and ~12MB as a CSV file.
"""

import os
import re
from datetime import datetime, timezone
from pathlib import Path

import pendulum
import structlog
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, task, task_group

from dags.common.core.constants import BASE_SQL_PATH, TAG_UTILS
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.utils.helper_functions import make_create_schema_task
from dags.delphi_geomap.crosswalk_loading import init_crosswalk_schema

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

DAG_ID = "geomap"
S3_KEY = DAG_ID
# Aux input for the GeoCorr build step; lives next to the geocorr_* files under
# the geomap/ prefix in S3.
CENSUS_REGIONS_S3_KEY = f"{S3_KEY}/census_regions_divisions.csv"
# Where the builds cache the public remote source files (delphi_utils per-year
# tables, SEER NCI HSA xls, state/HHS code tables). Lives under the geomap/
# prefix but in its own subdir so it never collides with the geocorr inputs or
# the crosswalk parquet outputs the loader scans for.
SOURCE_CACHE_S3_KEY = f"{S3_KEY}/sources"
# Legacy crosswalks are built from online-only data (no S3 input file). Their
# version_id is {year}0101. Built once if absent, then loaded like any other.
LEGACY_CROSSWALK_YEARS = (2019, 2020)
BACKDATE_CROSSWALK_VERSIONS = True

# VHA-enrollee crosswalk: a non-census crosswalk (population = VHA enrollment,
# vha_catchment populated) built by this DAG from a base census crosswalk plus two
# VHA source files under geomap/sources/vha/. The enrollees workbook is fetched from
# VHA_ENROLLEES_URL and cached here on first run; the facility map is internally
# produced (no public URL) and must be uploaded by hand. Produced here -- not by an
# offline script.
VHA_CROSSWALK_VERSION = "vha"
VHA_BASE_CROSSWALK_VERSION = "20251017"
VHA_SOURCE_S3_PREFIX = f"{SOURCE_CACHE_S3_KEY}/vha"
VHA_ENROLLEES_FILENAME = "VAEnrolleesByCounty.xlsx"  # cache basename under VHA_SOURCE_S3_PREFIX
VHA_FACILITY_S3_KEY = f"{VHA_SOURCE_S3_PREFIX}/fips_vha_facility.csv"


@dag(
    dag_id=DAG_ID,
    schedule=None,
    start_date=pendulum.DateTime(year=2020, month=2, day=1),
    catchup=False,
    tags=[TAG_UTILS],
    template_searchpath=[
        f"{BASE_SQL_PATH}/geo_crosswalk_manager",
        f"{BASE_SQL_PATH}/common",
    ],
    # One run at a time: concurrent runs would contend over the same staging
    # load tables and overwrite each other.
    max_active_runs=1,
    params={
        "rebuild_parquets": Param(
            default=False,
            type="boolean",
            description="Rebuild crosswalk parquets that already exist in S3 (geocorr, legacy and VHA). Needed after changing build code or an aux input such as state_regions.csv; a changed parquet is then reloaded and swapped in. Otherwise only missing parquets are built.",
        ),
        "refresh_source_cache": Param(
            default=False,
            type="boolean",
            description="Re-fetch the remote build sources (delphi_utils tables, SEER NCI HSA xls, state/HHS codes) and overwrite the S3 cache under geomap/sources/. Use when upstream data changes; otherwise the cached copies are reused for reproducibility.",
        ),
    },
)
def geo_crosswalk_dag():
    # Schema creation happens in one central, idempotent place (create_schemas.sql)
    # like every other DAG; init below only clears leftover staging tables.
    create_schemas = make_create_schema_task(DAG_ID, versioning_schema=None)

    @task
    def _db_init():
        init_crosswalk_schema(
            pg_hook=PostgresHook(postgres_conn_id=PG_CONN_ID),
            schema_name=DAG_ID,
        )

    db_init = _db_init()
    create_schemas >> db_init

    # Build crosswalk parquets from any raw geocorr_* files in S3. Each one is
    # written back as geomapper_crosswalk_YYYYMMDD.parquet, which the
    # get_new_crosswalk_files -> load -> register flow below then picks up.
    geocorr_files = get_geocorr_files_task(
        s3_bucket=AWS_S3_BUCKET,
        s3_prefix=S3_KEY,
        aws_conn_id=AWS_CONN_ID,
    )
    built_crosswalks = build_crosswalk_from_geocorr_task.partial(
        s3_bucket=AWS_S3_BUCKET,
        s3_prefix=S3_KEY,
        aws_conn_id=AWS_CONN_ID,
    ).expand(geocorr_s3_path=geocorr_files)

    # Build the legacy (online-only) crosswalks to S3 if they aren't there yet.
    legacy_crosswalks = ensure_legacy_crosswalks_task(
        s3_bucket=AWS_S3_BUCKET,
        s3_prefix=S3_KEY,
        aws_conn_id=AWS_CONN_ID,
    )

    # Build the VHA-enrollee crosswalk from the base census parquet + VHA sources.
    vha_crosswalk = ensure_vha_crosswalk_task(
        s3_bucket=AWS_S3_BUCKET,
        s3_prefix=S3_KEY,
        aws_conn_id=AWS_CONN_ID,
    )

    s3_paths_to_process = get_new_crosswalk_files_task(
        s3_bucket=AWS_S3_BUCKET,
        s3_prefix=S3_KEY,
        db_schema_name=DAG_ID,
        db_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
    )

    process_files = process_file_task_group.partial(
        s3_bucket=AWS_S3_BUCKET,
        aws_conn_id=AWS_CONN_ID,
        db_schema_name=DAG_ID,
        db_conn_id=PG_CONN_ID,
    ).expand(s3_path=s3_paths_to_process)

    # All build branches (geocorr + legacy + VHA) must finish before we list and
    # load. The VHA crosswalk derives from the freshly-built census base, so it
    # runs after the geocorr build, and must land before the loader lists files.
    db_init >> geocorr_files >> built_crosswalks >> s3_paths_to_process
    db_init >> legacy_crosswalks >> s3_paths_to_process
    built_crosswalks >> vha_crosswalk >> s3_paths_to_process
    s3_paths_to_process >> process_files


## Tasks
@task_group
def process_file_task_group(
    s3_path: str,
    s3_bucket: str,
    aws_conn_id: str,
    db_schema_name: str,
    db_conn_id: str,
):
    version_id = get_version_id_task(s3_path=s3_path)
    load_table_name = get_load_table_name(version_id, db_schema_name)
    load_schema = derive_load_schema_task(
        s3_path=s3_path,
        s3_bucket=s3_bucket,
        aws_conn_id=aws_conn_id,
    )
    valid_crosswalk = check_crosswalk_valid(load_table_name)

    load_crosswalk_file = S3ToPostgresOperator(
        task_id="load_crosswalk_file",
        aws_conn_id=aws_conn_id,
        postgres_conn_id=db_conn_id,
        s3_bucket=s3_bucket,
        s3_key=s3_path,
        postgres_table_name=load_table_name,
        schema_types=load_schema,
        mode="create",
    )
    source_file_etag = get_source_file_etag_task(
        s3_path=s3_path,
        s3_bucket=s3_bucket,
        aws_conn_id=aws_conn_id,
    )

    # Register the version and promote the staging table to its final name.
    # Aggregates are built on the staging table, so the swap below replaces the
    # crosswalk and its aggregates together.
    build_aggregates = build_crosswalk_aggregates_task(
        load_table_name=load_table_name,
        table_schema=load_schema,
        db_conn_id=db_conn_id,
    )
    register_crosswalk_version = register_crosswalk_version_task(
        version_id=version_id,
        source_file=s3_path,
        source_file_etag=source_file_etag,
        db_schema_name=db_schema_name,
        db_conn_id=db_conn_id,
        load_table_name=load_table_name,
        table_schema=load_schema,
    )
    # Redundant with the data dependencies; kept for readability.
    (version_id >> load_table_name >> load_crosswalk_file >> build_aggregates >> register_crosswalk_version)
    valid_crosswalk >> register_crosswalk_version
    source_file_etag >> register_crosswalk_version


# Raw GeoCorr inputs are named geocorr_YYYYMMDD[...].csv[.gz] under the geomap/
# prefix; the YYYYMMDD becomes the crosswalk version_id. A trailing suffix
# (e.g. a job id) after the date is tolerated, and the export may be gzipped
# (polars decompresses the bytes transparently on read).
GEOCORR_PATTERN = re.compile(r".*/geocorr_(\d{8})[^/]*\.csv(?:\.gz)?$")


@task
def get_geocorr_files_task(
    s3_bucket: str,
    s3_prefix: str,
    aws_conn_id: str,
    **context,
) -> list[str]:
    """List the raw geocorr_* files in S3 that still need a crosswalk parquet.

    A file whose geomapper_crosswalk_YYYYMMDD.parquet already exists is skipped
    unless the rebuild_parquets param is set.
    """
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    logger = structlog.get_logger("get_geocorr_files_task")
    rebuild = bool(context["params"].get("rebuild_parquets", False))
    keys = s3_hook.list_keys(bucket_name=s3_bucket, prefix=s3_prefix) or []
    to_build = []
    for key in keys:
        match = GEOCORR_PATTERN.match(key)
        if match and (rebuild or f"{s3_prefix}/geomapper_crosswalk_{match.group(1)}.parquet" not in keys):
            to_build.append(key)
    logger.info("Geocorr files to build", to_build=to_build)
    return to_build


@task
def build_crosswalk_from_geocorr_task(
    geocorr_s3_path: str,
    s3_bucket: str,
    s3_prefix: str,
    aws_conn_id: str,
    **context,
) -> str:
    """Convert one raw geocorr_* file into a normalized crosswalk parquet in S3.

    Reads the geocorr file (plain or gzipped) and the census aux table from S3,
    runs the GeoCorr build with the public GitHub/SEER tables served from the S3
    source cache, and writes geomapper_crosswalk_YYYYMMDD.parquet back under the
    same prefix.
    """
    from dags.common.pipeline.utils.crosswalk_build import (
        HHS_CODES_URL,
        NCI_HSA_URL,
        STATE_CODES_URL,
        build_geocorr_crosswalk,
        fetch_hhs_codes,
        fetch_nci_hsa,
        fetch_state_codes,
    )
    from dags.common.pipeline.utils.s3 import write_parquet_to_s3
    from dags.delphi_geomap.crosswalk_sources import get_or_cache_source

    match = GEOCORR_PATTERN.match(geocorr_s3_path)
    if not match:
        raise ValueError(f"Unexpected geocorr file name {geocorr_s3_path!r}; expected geocorr_YYYYMMDD*.csv[.gz].")
    version_id = match.group(1)
    refresh = bool(context["params"].get("refresh_source_cache", False))

    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    geocorr_bytes = s3_hook.get_key(geocorr_s3_path, s3_bucket).get()["Body"].read()
    census_bytes = s3_hook.get_key(CENSUS_REGIONS_S3_KEY, s3_bucket).get()["Body"].read()

    # Serve the supplemental remote tables from the S3 cache (fetch + store on
    # miss) so reruns don't re-hit GitHub/SEER.
    def cached(url: str) -> bytes:
        return get_or_cache_source(s3_hook, s3_bucket, SOURCE_CACHE_S3_KEY, url, refresh=refresh)

    crosswalk = build_geocorr_crosswalk(
        geocorr_csv=geocorr_bytes,
        census_csv=census_bytes,
        state_codes_df=fetch_state_codes(cached(STATE_CODES_URL)),
        hhs_codes_df=fetch_hhs_codes(cached(HHS_CODES_URL)),
        nci_hsa_df=fetch_nci_hsa(cached(NCI_HSA_URL)),
    )

    output_key = f"{s3_prefix}/geomapper_crosswalk_{version_id}.parquet"
    write_parquet_to_s3(crosswalk, s3_hook=s3_hook, s3_bucket=s3_bucket, s3_key=output_key)
    return output_key


@task
def ensure_legacy_crosswalks_task(
    s3_bucket: str,
    s3_prefix: str,
    aws_conn_id: str,
    **context,
) -> list[str]:
    """Build the legacy 2019/2020 crosswalk parquets to S3.

    These have no raw input file — they're assembled from online-only data — so
    rather than expecting a human to seed S3 we build them on demand. A year whose
    parquet already exists is skipped unless rebuild_parquets is set. The
    remote per-year tables and the SEER NCI HSA xls are served from the S3 source
    cache (fetched once, then frozen). Output keys are returned for logging.
    """
    from dags.common.pipeline.utils.crosswalk_build import (
        LEGACY_TABLE_FILES,
        NCI_HSA_URL,
        build_legacy_crosswalk,
        fetch_legacy_geomapper_tables,
        fetch_nci_hsa,
        legacy_source_urls,
    )
    from dags.common.pipeline.utils.s3 import write_parquet_to_s3
    from dags.delphi_geomap.crosswalk_sources import get_or_cache_source

    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    logger = structlog.get_logger("ensure_legacy_crosswalks_task")
    census_bytes = s3_hook.get_key(CENSUS_REGIONS_S3_KEY, s3_bucket).get()["Body"].read()
    refresh = bool(context["params"].get("refresh_source_cache", False))

    # NCI HSA is shared across years; cache it once (basename key).
    nci_hsa = fetch_nci_hsa(get_or_cache_source(s3_hook, s3_bucket, SOURCE_CACHE_S3_KEY, NCI_HSA_URL, refresh=refresh))

    rebuild = bool(context["params"].get("rebuild_parquets", False))
    built = []
    for year in LEGACY_CROSSWALK_YEARS:
        version_id = f"{year}0101"
        output_key = f"{s3_prefix}/geomapper_crosswalk_{version_id}.parquet"
        if not rebuild and s3_hook.check_for_key(output_key, s3_bucket):
            logger.info("Legacy crosswalk exists; skipping", output=output_key)
            continue
        # Per-year tables share basenames across years, so cache them under a
        # year subkey (geomap/sources/2019/fips_zip_table.csv, ...).
        sources = {
            name: get_or_cache_source(
                s3_hook,
                s3_bucket,
                SOURCE_CACHE_S3_KEY,
                url,
                filename=f"{year}/{LEGACY_TABLE_FILES[name]}",
                refresh=refresh,
            )
            for name, url in legacy_source_urls(year).items()
        }
        tables = fetch_legacy_geomapper_tables(year, sources=sources)
        crosswalk = build_legacy_crosswalk(year, census_csv=census_bytes, tables=tables, nci_hsa_df=nci_hsa)
        write_parquet_to_s3(crosswalk, s3_hook=s3_hook, s3_bucket=s3_bucket, s3_key=output_key)
        logger.info("Built legacy crosswalk", output=output_key)
        built.append(output_key)
    return built


# An empty geocorr list skips the mapped build; that must not skip this task.
@task(trigger_rule="none_failed")
def ensure_vha_crosswalk_task(
    s3_bucket: str,
    s3_prefix: str,
    aws_conn_id: str,
    **context,
) -> str:
    """Build the VHA-enrollee crosswalk parquet to S3.

    Reads the base census crosswalk (geomapper_crosswalk_{VHA_BASE_CROSSWALK_VERSION}),
    the enrollees workbook (fetched from VHA_ENROLLEES_URL and cached in S3 on first
    run, so no manual upload is needed), and the facility map from S3 (internally
    produced, no public URL). Rebases `population` onto VHA enrollment with
    vha_catchment populated, and writes geomapper_crosswalk_{VHA_CROSSWALK_VERSION}.parquet.
    The loader branch then validates, registers, and builds aggregates like any other
    version. Skipped when the parquet exists, unless rebuild_parquets is set.
    """
    from dags.common.pipeline.utils.crosswalk_build import (
        VHA_ENROLLEES_URL,
        build_vha_crosswalk,
        load_fips_vha_facility,
        load_vha_enrollees,
    )
    from dags.common.pipeline.utils.s3 import scan_parquet_from_s3, write_parquet_to_s3
    from dags.delphi_geomap.crosswalk_sources import get_or_cache_source

    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    logger = structlog.get_logger("ensure_vha_crosswalk_task")
    refresh = bool(context["params"].get("refresh_source_cache", False))

    output_key = f"{s3_prefix}/geomapper_crosswalk_{VHA_CROSSWALK_VERSION}.parquet"
    if not context["params"].get("rebuild_parquets", False) and s3_hook.check_for_key(output_key, s3_bucket):
        logger.info("VHA crosswalk exists; skipping", output_key=output_key)
        return output_key

    base_key = f"{s3_prefix}/geomapper_crosswalk_{VHA_BASE_CROSSWALK_VERSION}.parquet"
    base = scan_parquet_from_s3(s3_hook, s3_bucket, base_key).collect()
    facility = load_fips_vha_facility(s3_hook.get_key(VHA_FACILITY_S3_KEY, s3_bucket).get()["Body"].read())
    enrollees = load_vha_enrollees(
        get_or_cache_source(
            s3_hook,
            s3_bucket,
            VHA_SOURCE_S3_PREFIX,
            VHA_ENROLLEES_URL,
            filename=VHA_ENROLLEES_FILENAME,
            refresh=refresh,
        )
    )

    crosswalk = build_vha_crosswalk(base, facility, enrollees)

    write_parquet_to_s3(crosswalk, s3_hook=s3_hook, s3_bucket=s3_bucket, s3_key=output_key)
    logger.info("Built VHA crosswalk", output_key=output_key, rows=crosswalk.height)
    return output_key


# An empty geocorr list skips the mapped build; that must not skip this task.
@task(trigger_rule="none_failed")
def get_new_crosswalk_files_task(
    s3_bucket: str,
    s3_prefix: str,
    db_schema_name: str,
    db_conn_id: str,
    aws_conn_id: str,
) -> list[str]:
    """Get the crosswalk parquets in S3 that are new or changed since they were loaded.

    A file is up to date when `crosswalk_versions` has a row with the same
    source_file and the same S3 ETag. ETags are content hashes, so a parquet
    that is rebuilt to identical bytes is not reloaded.
    """
    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    logger = structlog.get_logger("get_new_crosswalk_files_task")
    keys = s3_hook.list_keys(bucket_name=s3_bucket, prefix=s3_prefix) or []
    # Filter to */geomapper_crosswalk_<version>.parquet: an 8-digit date (census)
    # or the literal VHA-enrollment crosswalk. Keep this in sync with the
    # allowed version_ids
    crosswalk_pattern = re.compile(r".*/geomapper_crosswalk_(?:\d{8}|vha)\.parquet$")
    crosswalk_keys = [x for x in keys if crosswalk_pattern.match(x)]
    registry = set(
        pg_hook.get_records(f"SELECT source_file, source_file_etag FROM {db_schema_name}.crosswalk_versions;")
    )
    logger.info("Registry crosswalks: ", registry=sorted(registry))
    to_load = [
        key
        for key in crosswalk_keys
        if (key, s3_hook.get_key(key, s3_bucket).e_tag.strip('"')) not in registry
    ]
    logger.info("Crosswalk files to load: ", to_load=to_load)
    if not registry and not to_load:
        raise ValueError(
            "No crosswalk files found in S3 or registry. Please add crosswalk files to S3 before running the DAG."
        )
    return to_load


@task
def get_version_id_task(s3_path: str) -> str:
    """Get the version ID for a given file path.

    The file path is expected to be "geomapper_crosswalk_<version>.parquet" where
    <version> is an 8-digit date (census) or a name like "vha". Extract <version>.
    """
    try:
        return Path(s3_path).stem.split("_")[2]
    except Exception as e:
        raise ValueError(
            f"Failed to get version ID for {s3_path}. Expected geomapper_crosswalk_<version>.parquet."
        ) from e


@task
def check_crosswalk_valid(load_table_name: str):
    # TODO: add checks:
    # 1. no geo_level has both a total value and contained values (e.g. Virgin Islands or other geos without Census tracts)
    # 2. check against stable known list of geos (e.g. the state files). Don't do this for levels which are known to vary a lot
    # 3. check that no region has negative values
    # 4. check that no region has too large of values
    # 5. check that no key is repeated
    pass


@task
def get_load_table_name(version_id: str, db_schema_name: str) -> str:
    """Create the name for the staging load table for the data from version_id.

    The staging table is renamed to `crosswalk_{version_id}` once the version
    is registered, so callers downstream should look up the final name through
    `crosswalk_versions` rather than reconstructing it.
    """
    return f"{db_schema_name}.crosswalk_raw_{version_id}"


@task
def derive_load_schema_task(s3_path: str, s3_bucket: str, aws_conn_id: str) -> dict[str, str]:
    """Read the parquet header from S3 and return a {column: pg_type} dict."""
    from dags.delphi_geomap.crosswalk_loading import fetch_parquet_schema_from_s3

    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    return fetch_parquet_schema_from_s3(s3_hook=s3_hook, s3_bucket=s3_bucket, s3_key=s3_path)


@task
def get_source_file_etag_task(s3_path: str, s3_bucket: str, aws_conn_id: str) -> str:
    """Get the etag for a given file path."""
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    return s3_hook.get_key(s3_path, s3_bucket).get()["ETag"].strip('"')


@task
def build_crosswalk_aggregates_task(
    load_table_name: str,
    table_schema: dict[str, str],
    db_conn_id: str,
):
    """Build the precomputed aggregate tables next to the staging crosswalk table."""
    from dags.delphi_geomap.crosswalk_loading import build_crosswalk_aggregates

    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    geo_cols = [col for col in table_schema if col != "population"]
    build_crosswalk_aggregates(pg_hook, load_table_name, geo_cols)


@task
def register_crosswalk_version_task(
    version_id: str,
    source_file: str,
    source_file_etag: str,
    db_schema_name: str,
    db_conn_id: str,
    load_table_name: str,
    table_schema: dict[str, str],
    **context,
):
    """Swap the staged crosswalk and its aggregates in as the version, replacing any previous load."""
    from dags.delphi_geomap.crosswalk_loading import insert_crosswalk_version

    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    if BACKDATE_CROSSWALK_VERSIONS and version_id.isdigit():
        timestamp = datetime.strptime(version_id, "%Y%m%d").replace(tzinfo=timezone.utc)
    else:
        # Non-dated versions (e.g. "vha") have no census date.
        timestamp = datetime.now(timezone.utc)
    insert_crosswalk_version(
        pg_hook=pg_hook,
        schema_name=db_schema_name,
        version_id=version_id,
        source_file=source_file,
        source_file_etag=source_file_etag,
        load_table_name=load_table_name,
        created_timestamp=timestamp,
        table_schema=table_schema,
    )


geo_crosswalk_dag()


if __name__ == "__main__":
    geo_crosswalk_dag().test()
