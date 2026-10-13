# Design choices for FluSurv-NET

<!--
After filling this out, place in folder with the relevant dag.
It will act as a record of our decisions and be useful for future reference.
-->

### Short description of raw data
<!--
What is the format of the raw data?
Where do we fetch it from?
What observations do we get?
etc
-->

[FluSurv-NET](https://www.cdc.gov/fluview/overview/influenza-hospitalization-surveillance.html) is CDC's Influenza Hospitalization Surveillance Network: population-based surveillance for laboratory-confirmed influenza-associated hospitalizations, covering select counties in EIP states plus additional IHSP states.

Unlike the other CDC sources in this repo (nrevss, nhsn), FluSurv-NET has no Socrata dataset or flat-file download. It's served by CDC's internal **GRASP** ("Geospatial Research, Analysis, and Services Program") API, which backs several GIS-hosted flu dashboards. Fetching it requires emulating the browser dashboard's own requests:

1. An empty metadata POST (`{"appversion": "Public", "key": "", "injson": []}`) returns available catchments (locations), seasons, strata labels, and a `loaddatetime` (CDC's last-update date, used as our "issue").
2. A second POST per catchment (`{"appversion": "Public", "key": "getdata", "injson": [{networkid, catchmentid, seasonid}, ...]}`) returns weekly rate observations for that catchment across the requested seasons.

See `dags/delphi_flusurv/utils/grasp_client.py` for the client, metadata parsing, strata-id → signal-name mapping, and response flattening.

**Known upstream bug (fixed here, not yet fixed in delphi-epidata):** CDC dropped the `/GRASP/` path segment from these GIS-hosted apps at some point in 2025/2026 -- the same class of break already fixed for the sibling `fluview` dashboard in delphi-epidata commit `ea58dd77`, which wasn't extended to `flusurv`. delphi-epidata's committed `src/acquisition/flusurv/constants.py` still points at `https://gis.cdc.gov/GRASP/Flu3/`, which 404s; the correct base is `https://gis.cdc.gov/Flu3/`. This pipeline uses the corrected URL. Flagged for a separate fix in delphi-epidata.

Each observation reports a single demographic stratum (age band, race, sex, or flu type A/B) or the overall rate, for one location and one epiweek. We treat every stratum as a distinct signal (`rate_overall`, `rate_age_0`, `rate_race_white`, ...) -- 28 in total, ported from delphi-epidata's `EXPECTED_GROUPS`.

### Publishing restrictions
<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

Public domain: CDC data, [government work](https://www.usa.gov/government-works).
`delphi-epidata` already publishes this dataset publicly via the `flusurv` endpoint with no restrictions; we're mirroring that.

### Values
<!--
What columns are available (names, meaning, data types)?
Which do we want to mirror, and back up but not mirror?
What are the units of the raw data?
Which units to we want to keep vs transform (e.g. percents to proportions)?
-->

GRASP reports a **rate** (hospitalizations per 100,000 population in the catchment) per `(location, epiweek, stratum)`. We mirror every stratum GRASP reports, with no transformation of units.

| Column (raw, flattened) | Data Type | Meaning | Output |
| --- | --- | --- | --- |
| `location` | string | Catchment code, e.g. `CA`, `NY_albany`, `network_all` | derived into `geo_type`/`geo_value` |
| `epiweek` | int (`YYYYWW`) | Epiweek the observation covers | dropped after deriving `time_value` |
| `time_value` | date | Saturday ending `epiweek` | `time_value` |
| `season` | string | CDC's human-readable season label, e.g. `2025-26` | dropped (fully derivable from `epiweek`) |
| `rate_overall`, `rate_age_*`, `rate_race_*`, `rate_sex_*`, `rate_flu_*` (28 columns) | float | Hospitalization rate per 100,000 for that stratum | one `signal` per column, unpivoted |

Every `rate_*` column becomes its own `signal` value in the long table, named after the raw column itself (not remapped/abbreviated), to stay consistent with the field names already documented in delphi-epidata's `docs/api/flusurv.md` -- anyone who knows that API already knows these names.

We do **not** carry the numeric `epiweek` or descriptive `season` columns into the long table; both are either redundant with `time_value` or purely descriptive.

Don't add in RSV and COVID yet, only after migration date (unless it's easy).

#### Demographic splits

Many groups: age groups (many many, and many overlapping), race/ethnicity, sex, flu A/B.

TODO: add info about these legacy signals to epiportal

#### Backfill

Significant


### Uncertainty
<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

None available from the source. GRASP reports only point-estimate rates, not sample sizes, standard errors, or the underlying hospitalization counts.

### Temporal granularity
<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

- **Period covered per row:** One MMWR epiweek (Sunday-Saturday).
- **Temporal anchor:** `time_value` = the Saturday ending the epiweek (computed from GRASP's `mmwrid` via the `epiweeks` package; matches NHSN's own Saturday-anchoring convention).
- **Publication cadence:** Weekly, per CDC's `loaddatetime`.
- **Coverage start:** 2003w40 (GRASP's earliest reported week).
- **Revisions:** GRASP only exposes its *current* best-known values -- there's no API for "what did this look like as of an earlier issue." Our own ingest history is the version record. `report_ts_nominal` is the key's fetch stamp, held on the day of CDC's `loaddatetime` (the S3 key's folder); see `docs/REPORT_TIME.md`. This differs from delphi-epidata, whose `issue` was the *epiweek* of `loaddatetime` and whose `release_date` was Delphi's fetch date. History before the cutover comes from replaying the legacy table, where `source_date` is the legacy `release_date` (the closest proxy available), so pre-cutover versions are stamped a few days later than CDC's load date. See `README.md` for the replay details.
- **Revision volume (from the legacy record):** about 7% of re-issued cells change value (14% for `rate_overall`); the rest are identical re-publications that versioning compresses away. Strata are revised retroactively: the Nov 2025 bulk load shifted ~40% of pre-2022 cells by small amounts, and the 2024-25 season moved ~3-6% downward across all strata in mid-2026, consistent with population-denominator updates.

### Geolevels and geoaggregation
<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

GRASP reports 23 catchments (22 in delphi-epidata's `labels/flusurv_locations.txt`, plus North Carolina, which joined in 2023-24).
Participating regions were chosen to be representative of the entire country, demographically, etc (without having to actually track all states).
Each Flusurv-NET "catchment" area is a contiguous set of counties that agreed to participate in datasharing, that have very sparsely populated boundaries so that we can be quite sure that people within that catchment went within the catchment for medical care.

- **18 US "states"** (sentinel catchments, not full-state population coverage): CA, CO, CT, GA, IA, ID, MD, MI, MN, NC, NM, OH, OK, OR, RI, SD, TN, UT. Several are historical only: ID, OK and SD end in 2011, RI in 2013, IA is intermittent (last data 2022), and OH has no data after 2025w17. We carry every catchment's history as-is.
- **2 NY sub-state sites:** `NY_albany`, `NY_rochester`.
- **3 network-wide aggregates:** `network_all`, `network_eip`, `network_ihsp` (CDC-computed rollups across the whole FluSurv-NET / EIP / IHSP networks respectively). **Their membership changes over time** as sites join and leave (roughly 10 sites in 2003-04, 17-18 from 2010-11, NC added 2023-24, OH gone from 2025-26). Because these are per-100k rates over the covered population rather than summed counts, a site leaving changes *what population is represented* but does not mechanically shift the level. We publish them unchanged; consumers should read CDC's methods page for the site roster by season.

The `state` map in `utils/constants.py` covers every US state, not just the ones GRASP reports today, so a newly added catchment reported under a state name, as in the current naming scheme, will be ingested rather than skipped.

**Decision as of Aug 4 2026:** the "states" are mirrored as `geo_type='state'` (joinable with other state-level indicators via the normal 2-letter code), everything else gets a new custom `geo_type='flusurv_site'`. We deliberately do **not** run this data through the standard geo crosswalk (`run_geomap`) to produce `hhs`/`census_region`/`census_division`/`nation` rollups: these are non-representative sentinel catchments, not full-population samples, so a population-weighted aggregate across them would imply a level of national coverage the data doesn't have. This matches delphi-epidata's own behavior (it serves `location` as a single flat field with no derived aggregates).

As of Sept 4 2026, agree that we should report each catchment as `geo_type='state'` as the state that contains it.
Agree that this "state" data should generally NOT be geoaggregated to our standard set of geotypes.
This is because catchments were designed to be nationally representative.
We don't know anything about how representative they are at lower geotypes (TODO Roni thinks it's possible that they are also representative at HHS level and that we could geomap to that level).
Aggregating to national level should be fine, though -- this should be essentially what the `network_*` geos report.

However, not sure that `flusurv_site` geo_type is useful.

TODO maybe `NY_albany` and `NY_rochester` could be mirrored under MSA? Yeah, makes sense. Note in docs "Not necessarily true MSAs, but"
TODO Not sure about `network_*` -- they're national, more or less, but have 3 types.
Are the networks even important to distinguish? Note: important to keep if we want to mirror exactly. Also they're available in our legacy system, so if we want to match that, should keep.
Report `network_all` as "national" -- but note in docs.
Report the other two networks as special values also at the "nation" level.
E.g. from `network_all`, report "pct_positive" at "nation" level.
From `network_eip`, report "pct_positive_eip" at "nation" level, etc.

- TODO (future question for documentation) do catchments cross state boundaries? usually referred to by state name, and organized by state that the catchment falls within, so think that they usually/always/mostly fall within a single state. Roni thinks there may be papers out there using this data that address this.
- TODO aggregate to nation just by averaging together catchment areas by pop -- they're designed to be representative of the nation as a whole
- Should we disaggregrate catchments into counties and then reaggregate counties to our set of standard geolevels? No, we're missing many counties so no reason to do this

TODO what counties, etc to catchments map to? if we had that maybe would change our decision

**Decision:** the real states get `geo_type='state'` (joinable with other state-level indicators via the normal 2-letter code); the two NY sub-state sites get `geo_type='msa'` with their real CBSA codes (`NY_albany`→`10580`, `NY_rochester`→`40380`); `network_all` (CDC's own whole-network rollup) gets `geo_type='nation', geo_value='us'`, matching the `nation`/`us` convention other indicators (nssp, nhsn) already use; `network_eip`/`network_ihsp` (CDC's EIP-only/IHSP-only partial-network rollups, not a standard geo) get a custom `geo_type='misc'`. None of these are aggregates we compute ourselves -- each is already CDC's own reported value at that catchment, just relabeled with the geo identity it actually has. We still deliberately do **not** run FluSurv-NET through the standard geo crosswalk (`run_geomap`) to produce `hhs`/`census_region`/`census_division` rollups **across states**: those would be population-weighted aggregates over non-representative sentinel catchments, implying a level of coverage the data doesn't have. This matches delphi-epidata's own behavior (it serves `location` as a single flat field with no derived aggregates).

### Privacy and censoring
<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

None needed -- CDC publishes already-aggregated rates, no censoring or DP applied on our end (matches delphi-epidata).

### Smoothing
<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
Implementation-wise, smoothing goes through the shared macro — see docs/SMOOTHING.md.
-->

None. GRASP publishes finished weekly rates directly (no raw counts to smooth ourselves), and data is already at the weekly level.

### Order of processing
<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

N/A, not doing any special processing where order matters.

#### Asset pipeline (`flusurv_asset_ingestion`)

1. **Check for updates** (`check_for_updates`): a single metadata POST; compares GRASP's `loaddatetime` against the `source_date` of our latest S3 file.
2. **Pull** (`pull_from_api`): metadata POST + one data POST per catchment (~23 calls), flattened into one row per `(location, epiweek)`, uploaded as a single gzipped CSV keyed `flusurv/{loaddatetime}/grasp_{fetch_ts}.csv.gz`. Scheduled runs request `DEFAULT_MAX_AGE_WEEKS` (52) of history per catchment, which selects the current and previous season; the `max_age_weeks` DAG param overrides this for a manual full-history pull. The hardcoded `mmwrid` offset is validated against the metadata's own `mmwr` table on every pull and the task fails on any mismatch.
3. **Emit asset event** (`add_asset_metadata`).

Observations for strata we don't map (e.g. the influenza A subtypes, see the TODO in `README.md`) are logged and skipped, as in delphi-epidata.

#### Pipeline (`flusurv`)

1. **Pull** (`pull_flusurv_from_s3`): raw CSV into a staging table.
2. **Normalize** (`normalize_flusurv_table`): cast columns, derive `geo_type`/`geo_value` from `location` (state-code allowlist -> `state`; `NY_albany`/`NY_rochester` -> `msa`; `network_all` -> `nation`; `network_eip`/`network_ihsp` -> `misc`).
3. **Insert long table** (`insert_long_table`): one statement unpivots all 28 `rate_*` columns into the long table. NULL cells are not inserted, so a stratum absent from one pull never overwrites or closes an earlier value (versioning deletes are disabled). Rows where every rate is NULL (future weeks of the in-progress season) therefore contribute nothing.
4. **Version** (`make_versioning_tasks`).
5. **Cleanup**: drop temp staging tables.

No smoothing, no geoaggregation step -- see above. `time_window_days` is left at its default (-1): the previous-season refresh in each pull carries real revisions, so we do not imitate delphi-epidata's 52-week lag cutoff.

#### Backfill (`flusurv_backfill_asset`)

Same shape as nrevss/nhsn/nchs_mortality: replays files already archived in S3 under `flusurv/`, one asset event per file in `source_date` order. The archive is seeded from the legacy `epidata.flusurv` table by `tools/legacy_data/flusurv_to_pseudo_raw.py` (one file per legacy issue through 2026w32) and grows with every live pull thereafter. GRASP itself has no snapshot history to replay.

### Indicator sets (default is 1 source-pathogen combo = 1 set)
<!--
Are we using the default or defining another grouping?
-->

Default: one set per `rate_*` signal (28 sets total). Not grouped by pathogen since FluSurv-NET only covers influenza (the `rate_flu_a`/`rate_flu_b` split is itself one of the 28 signals, not a separate axis to group by).

### Display names for EpiPortal and EpiVis
<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

TBD.

### Source and indicator names for API
<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

Source name: `flusurv`

Signal names: the raw `rate_*` column name itself (e.g. `rate_overall`, `rate_age_0`, `rate_race_white`, `rate_sex_male`, `rate_flu_a`) -- see `dags/delphi_flusurv/utils/constants.py::EXPECTED_GROUPS` for the full list, and `docs/api/flusurv.md` in delphi-epidata for the human-readable strata definitions.
