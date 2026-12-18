# Geomap and the crosswalks

Indicator DAGs convert data between geographic levels (county to state, zip to
county, and so on) with one shared engine and one shared set of crosswalk tables.
The `geomap` DAG builds and loads the crosswalks. The architecture notes and the
steps for adding a geo type are in the
[Geomapping-Documentation wiki](https://github.com/cmu-delphi/epidata-etl/wiki/Geomapping-Documentation).

## What a crosswalk is

One row per smallest intersection of the geos we support (a county-zip cell for
GeoCorr), with that cell's `population` and a column per geo: `county`, `zip`,
`state`, `state_num`, `state_name`, `msa`, `hrr`, `hsa_dha`, `hsa_nci`, `hhs`,
`census_region`, `census_division`, `state_region`, `nation`, name columns, and
the VHA columns. The schema is `CROSSWALK_PARQUET_SCHEMA` in
`dags/common/pipeline/utils/crosswalk_schema.py`. Loading rejects any parquet that
doesn't match it, and sentinel strings (`""`, `NA`, ...) become NULL.

Each version is one Postgres table plus two derived tables that the geomap SQL reads:

- `geomap.crosswalk_<version>`: the parquet as loaded.
- `geomap.crosswalk_<version>_geo_pop`: total population per (geo type, geo value).
- `geomap.crosswalk_<version>_pairs`: population in the intersection of every
  (from geo, to geo) pair.
- `geomap.crosswalk_versions`: the registry mapping a version id to its table.

## Versions

| Version | Built from | Used for |
| --- | --- | --- |
| `20251017` | GeoCorr 2022 export `geocorr_20251017.csv` | the default for every indicator except those below |
| `20200101` | legacy delphi_utils tables for 2020 | claims and nickel, pinned because GeoCorr lacks FIPS codes they use |
| `20190101` | legacy delphi_utils tables for 2019 | no DAG pins it |
| `vha` | the `20251017` crosswalk with `population` replaced by VHA county enrollment, plus facility catchments | VHA respiratory only |

## Where the data comes from

- **GeoCorr export:** pulled by hand from the Missouri Census Data Center
  (geocorr2022) by a statistical developer, named `geocorr_YYYYMMDD.csv`, and
  uploaded to `s3://<bucket>/geomap/`. Gives county, zip, msa (CBSA), hrr, hsa_dha
  and population.
- **Added at build time:**
  - state names and HHS regions (public delphi_utils GitHub tables),
  - NCI Health Service Areas (SEER spreadsheet, `hsa_nci`),
  - `geomap/census_regions_divisions.csv` (census region and division per state),
  - `geomap/state_regions.csv` (California RPHO regions per county; every other
    county is NULL).
  - The remote tables are cached in S3 under `geomap/sources/` on first fetch.
    Rerun with the `refresh_source_cache` param to refetch.
- **MSA sentinel:** GeoCorr's "not in a CBSA" becomes a synthetic per-state code
  (`90000 + state FIPS`, named `Non-metro, <state>`), so those counties still sum.
- **VHA:** the enrollees workbook is fetched and cached, the facility map
  (`geomap/sources/vha/fips_vha_facility.csv`) is internal and uploaded by hand.

Local copies of the checked-in inputs live in `tests/data/full/geomap`.
`just load-minio-test-data` copies them to local MinIO and `just crosswalk-push`
uploads them to dev or prod.

## The `geomap` DAG

Manual runs only, one at a time. Deploys do not trigger it, so run it yourself
(`uv run tools/etl.py airflow trigger geomap --quiet-window --wait`, or from the
Airflow UI) when a crosswalk input or the build code changes: a new `geocorr_*`
file or aux CSV in S3, or an edit to the build. Crosswalks change about once a
quarter, mostly by adding versions.

1. Drop leftover `crosswalk_raw_*` staging tables and create the registry if it
   is missing. Loaded versions are not touched.
2. Build a crosswalk parquet for each `geocorr_*` file, and for the 2019 and 2020
   legacy years and VHA, only when the parquet doesn't exist yet. Set the
   `rebuild_parquets` param to overwrite existing ones.
3. Load every parquet that is new or whose S3 ETag differs from the one stored
   in `crosswalk_versions.source_file_etag`: load it to a staging table, build
   its derived tables, then in one transaction replace the version's tables and
   registry row. DAGs that are running see either the old version or the new
   one, and unchanged versions are never touched.

After changing build code or an aux input (such as `state_regions.csv`), run once
with `rebuild_parquets` on. The changed versions are reloaded and the rest are
left alone. A pinned version can change under an indicator that way, so rerun
the affected DAGs for any column they use.

To add a version, drop a new `geocorr_YYYYMMDD.csv` in S3 and run the DAG.
Indicator DAGs pin a version and migrate on purpose.

## The engine: `run_geomap`

`dags/common/pipeline/operators/geomap_operator.py`, with SQL in
`include/sql/common/geomap/`. A DAG resolves its pinned version with
`resolve_crosswalk_table_task(version_id=...)` and passes the table name in.

Every source value is split across targets by the population in each
(from, to) intersection. County to state is exact because a county is inside one
state; zip to county is a real split. Two choices:

| | `rate_like=True` | `rate_like=False` |
| --- | --- | --- |
| For | percentages, per-100k rates | counts |
| Result | population-weighted average over the target, with non-reporting sources counted as zero | sum of the allocated values |
| Fill | `missing_fill_ave=True` fills missing geos with the weighted average of the reporting ones; `False` fills zero | same switch |

## Which DAGs use it

| DAG | Version | From to to | `rate_like` |
| --- | --- | --- | --- |
| claims_data | `20200101` | county to msa, hhs, state, state_region, census_region, census_division, nation | no |
| sleepcycle | `20251017` | county to the same set | no |
| nssp | `20251017` | state name and county to the coarser geos | yes |
| nhsn | `20251017` | state to hhs, census_region, census_division, nation | per signal |
| nrevss | `20251017` | state to hhs, census and nation | both |
| nndss | `20251017` | state name to coarser geos | no |
| pophive | `20251017` | state_num to state and hhs | per signal |
| quartz | `20251017` | zip to geos | no |
| nickel | `20200101` | zip to county, then to coarser geos | no |
| nwss, nwss_wval | `20251017` | sewershed and wval sites to geos (see each DAG) | wval yes |
| vha_respiratory | `vha` | vha_catchment or state to geos | no |
| nchs_mortality | `20251017` | none: data is already state and nation | n/a |

The table is a summary: the call sites are the source of truth, so search for
`run_geomap(`.

## Adding a geo level

1. Add the column to `CROSSWALK_PARQUET_SCHEMA` and fill it in the build
   functions in `crosswalk_build.py`.
2. Add the name to `LIT_GEO_KEY_TYPES` in `geomap_operator.py`.
3. Rebuild and load the crosswalk (a new version id or drop the table).
4. Add the geo to a DAG's target list.

`state_region` is the worked example: it comes from a checked-in county table, is
NULL outside California, and was added to claims and sleepcycle only. NSSP can't
produce it (see `dags/delphi_nssp/docs/GEOGRAPHY.md`).
