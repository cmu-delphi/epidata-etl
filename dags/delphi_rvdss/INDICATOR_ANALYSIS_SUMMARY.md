# Design choices for Canadian RVDSS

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

[RVDSS](https://health-infobase.canada.ca/respiratory-virus-surveillance/about.html) (Respiratory Virus Detection Surveillance System) is a weekly Canadian respiratory-virus lab-testing dataset published by the Public Health Agency of Canada (PHAC). Sentinel labs across Canada report test/positivity counts for SARS-CoV-2, influenza (with A/B and A-subtype breakdowns), RSV, HPIV (with subtype breakdowns), adenovirus, hMPV, EV/RV, and HCoV, at nation/region/province/lab geo levels.

The source has had two eras with completely different formats:

- **Pre-June-2024**: weekly blog-post-style HTML reports (`canada.ca` and, for older seasons, `phac-aspc.gc.ca`), one page per week, requiring HTML table scraping with a decade of one-off format quirks (see delphi-epidata's `src/acquisition/rvdss/pull_historic.py` -- dozens of hardcoded per-season/week date-typo and format fixes, two URL schemes, French-language table headers in at least one season, an off-by-one week-53 bug in the 2014-2015 season, etc.).
- **Since ~June 2024**: a dashboard serving plain CSV files directly (`RVD_UpdateDate.csv` for the "last updated" date, `RVD_CurrentWeekTable.csv` for data -- see below).

This pipeline only replicates the **current dashboard era** for live/ongoing ingestion. See "Order of processing" below for why historical backfill takes a different approach than re-scraping the pre-2024 HTML reports.

`RVD_CurrentWeekTable.csv`, despite its name, contains every week of the *entire current season* (not just "this week"), one row per `(week, ReportingLaboratory)`. `ReportingLaboratory` mixes nation ("Canada"), region ("Atlantic", "Prairies", "Territories", plus British Columbia/Ontario/Quebec acting as their own region), province (full province names), and -- for Ontario and Quebec specifically -- individual public-health-lab names. All classification into `geo_type`/`geo_value` happens in SQL (`include/sql/rvdss/normalize_table.sql`), ported from delphi-epidata's `utils.create_geo_types`/`abbreviate_geo`.

**A serious finding, not a bug in this pipeline:** delphi-epidata's own production `rvdss` data was found (via direct query against `api.delphi.cmu.edu/epidata/rvdss/`) to stop dead at epiweek 2024w34 (~Aug 24, 2024) and to have nothing before 2015w35, despite docs claiming coverage back to 2013w36. The live dashboard itself is healthy and current (verified directly: `RVD_UpdateDate.csv` returned "2026-07-31" when checked). This means production's RVDSS acquisition has likely been broken since the dashboard-format transition (~2 years of missing data as of this writing) -- worth flagging for a fix in delphi-epidata separately from this port.

### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

Public: [Open Government Licence - Canada](https://open.canada.ca/en/open-government-licence-canada). delphi-epidata already publishes this dataset publicly via the `rvdss` endpoint with no restrictions; we're mirroring that.

### Values

<!--
What columns are available (names, meaning, data types)?
Which do we want to mirror, and back up but not mirror?
What are the units of the raw data?
Which units to we want to keep vs transform (e.g. percents to proportions)?
-->

38 signals per `(geo_type, geo_value, time_value)`, mirroring delphi-epidata's `rvdss` DDL exactly (minus the `year` column, fully derivable from `time_value`):

| Raw column(s) | Derived signal(s) | Notes |
| --- | --- | --- |
| `test_sarscov2`, `pos_sarscov2` | `sarscov2_tests`, `sarscov2_positive_tests`, `sarscov2_pct_positive` | pct = positive/tests*100 |
| `test_flu`, `pos_flu` | `flu_tests`, `flu_positive_tests`, `flu_pct_positive` | |
| (none -- copies of `flu_tests`) | `flua_tests`, `flub_tests` | Flu panels aren't split by subtype at the *test* level, only at the *positive* level -- these are always exact copies of `flu_tests` |
| `pos_flua_h1`, `pos_flua_h3`, `pos_flua_uns`, `pos_flua`, `pos_flub` | `fluah1n1pdm09_positive_tests`, `fluah3_positive_tests`, `fluauns_positive_tests`, `flua_positive_tests`, `flua_pct_positive`, `flub_positive_tests`, `flub_pct_positive` | pct denominators are `flu_tests` |
| `test_rsv`, `pos_rsv` | `rsv_tests`, `rsv_positive_tests`, `rsv_pct_positive` | |
| `test_hpiv`, `pos_hpiv_1..4`, `pos_hpiv_untyp` | `hpiv_tests`, `hpiv1..4_positive_tests`, `hpivother_positive_tests`, `hpiv_positive_tests` (reported total if present, else sum of the 5 subtypes; NULL if all 5 are NULL), `hpiv_pct_positive` | The live CSV has no HPIV total; backfill files carry production's total as `pos_hpiv`, because many pre-2024 reports gave a total without subtypes. |
| `test_adv`, `pos_adv` | `adv_tests`, `adv_positive_tests`, `adv_pct_positive` | |
| `test_hmpv`, `pos_hmpv` | `hmpv_tests`, `hmpv_positive_tests`, `hmpv_pct_positive` | |
| `test_evrv`, `pos_evrv` | `evrv_tests`, `evrv_positive_tests`, `evrv_pct_positive` | |
| `test_hcov`, `pos_hcov` | `hcov_tests`, `hcov_positive_tests`, `hcov_pct_positive` | |

All `*_pct_positive` derivations guard against divide-by-zero (`NULL` when the denominator is `NULL` or `0`) -- Postgres raises a hard error on float division by zero, unlike some other engines.

**Missingness:** the current dashboard's CSVs use `"N/A"` as a missing-value sentinel (not just blank cells) -- confirmed directly against a live pull (some territories don't report HPIV/ADV/HMPV/EVRV/HCoV subtype breakdowns some weeks). `normalize_table.sql` chains a few observed/documented sentinel spellings (`N/A`, `NA`, `NC`, `NR`, `Not tested`, `Not Available` -- per `docs/api/rvdss.md`'s "Missingness" section) through `NULLIF` before casting.

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

None published by the source beyond the raw test/positive counts themselves (from which sample size is already implicit via `*_tests`).

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

- **Period covered per row:** one week (`date` in the raw CSV is already a clean ISO date, no epiweek-math needed unlike flusurv).
- **Publication cadence:** weekly, "typically the Thursday or Friday after the end of an epiweek" (~5 days) per delphi-epidata's docs (biweekly for a stretch in June-Aug 2025, per the same docs).
- **Coverage start:** 2013w36 per delphi-epidata's docs (though production's own actual earliest available data was found to be 2015w35 -- see the staleness note above).
- **Revisions:** significant -- delphi-epidata's docs report most observations get &lt;3 revisions, with 90% finalizing within 1-3 weeks and 95% within 3-4 weeks, varying notably by virus (`sarscov2`/`flub` finalize fast; `fluah3`/`adv` finalize slowly, 30-40 days).

**Decision:** unlike delphi-epidata (which derives a version/issue date from the dashboard's own stated "last updated" date, or -- for historical HTML reports -- a reconstructed page-last-modified heuristic), this pipeline uses **ingestion time** (the key's pull stamp, see `docs/REPORT_TIME.md`) as `report_ts_nominal`, not the dashboard's self-reported update date. In practice these are usually within a day of each other since the asset DAG's update-check sensor polls regularly; the (rare) discrepancy is deliberately not modeled to keep this consistent with the rest of the codebase rather than a special case.


### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

Reported directly by source (no geoaggregation performed by us):

- **`nation`**: `ca` (Canada).
- **`region`**: `atlantic`, `prairies`, `territories` (true multi-province aggregates) plus `bc`, `on`, `qc` (British Columbia/Ontario/Quebec are simultaneously their own region *and* their own province -- PHAC reports them once; we duplicate that row under both `geo_type`s in SQL, matching delphi-epidata's `duplicate_provincial_detections`).
- **`province`**: the 13 standard 2-letter codes (`nl, pe, ns, nb, qc, on, mb, sk, ab, bc, yt, nt, nu`).
- **`lab`**: individual public-health labs, reported only for Ontario and Quebec (confirmed against production: names like `hamilton phl`, `québec chaudière appalaches`, etc.).

**Accented lab names:** lab names with accented characters (French Quebec lab names) are lowercased but not accent-folded.
Production's API also keeps the accents (e.g. `montréal laval`, `région nord est`), so lab `geo_value`s match production exactly (confirmed in the 2026-10-14 parity check).

Nation, province groups (TODO what is the formal name? "Health region"?), provinces, labs (TODO useful to Canadian public health folks? correspond to geographic division? provinces with no labs reported actually have multiple public health labs?)

TODO geomapping support? provinces and nation already supported, need something for "health regions". labs?

TODO need more info about the labs. Cover full population/all the tests run? Clinical or public health labs? Talk to Dan and to the PHAC guy we emailed before.
How are provincial/regional values calculated? Only from labs?
TODO publish labs if they're geographically distinguishable (e.g. if labs get samples collected _near_ them -- check if this is the case)

TODO Labs would need new geotype

### Privacy and censoring

<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

None needed -- matches delphi-epidata (no censoring/DP applied there either).

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
Implementation-wise, smoothing goes through the shared macro — see docs/SMOOTHING.md.
-->

None. Already weekly, and PHAC publishes finished counts (no raw sub-weekly data to smooth ourselves).

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

#### Asset pipeline (`rvdss_asset_ingestion`)

`RVD_CurrentWeekTable.csv` is a plain CSV (no bespoke JSON/HTML parsing needed, unlike flusurv's GRASP API), so this asset reuses the generic `HttpToS3Operator` directly -- no custom hook. `check_for_updates` compares the dashboard's own `RVD_UpdateDate.csv` timestamp (two observed formats: `YYYY-MM-DD HH:MM:SS` and `M/D/YYYY H:MM:SS`) against our last S3 upload.

#### Pipeline (`rvdss`)

1. **Pull** (`pull_rvdss_from_s3`): raw CSV into a staging table.
2. **Normalize** (`normalize_rvdss_table`): all transformation happens here in SQL -- column renames, `geo_type`/`geo_value` classification, `*_pct_positive` derivation, `hpiv_positive_tests` (reported total, else subtype sum), `flua_tests`/`flub_tests` copies, and the BC/ON/QC province+region duplication.
3. **Insert signals** (`process_signal_tasks`): fan out across all 38 derived signal columns; unpivot into the long table.
4. **Version** (`make_versioning_tasks`).
5. **Cleanup**: drop temp staging tables.

No smoothing, no geoaggregation step.

#### Backfill (`rvdss_backfill_asset`) -- bootstraps from delphi-epidata's production API instead of re-scraping PHAC's historical HTML reports

Faithfully porting `pull_historic.py` (dozens of hardcoded season/week-specific patches across a decade of format changes -- see the "Short description" section above) is large, fragile effort for value that's mostly redundant with work delphi-epidata's production system already did once. Instead, `rvdss_backfill_asset` bootstraps history directly from `api.delphi.cmu.edu/epidata/rvdss/`:

1. Fetches every `(geo_type, geo_value, epiweek)` row production has in the requested `start_date`/`end_date` range (one bulk request per geo_type using `geo_values=*`).
2. Groups rows by their reported `issue` date (457 distinct issues across 2015w35-2024w34) and emits **one asset event per issue group** -- mirroring nrevss/nhsn's "one event per historical snapshot" shape -- so backfilled rows get a real historical `report_ts_nominal` (the issue date production published that value under, at `T160000` UTC), not "today" for everything.
`issue` is a calendar date (usually a Thursday, sometimes Mon-Fri), not an epiweek; 5 weeks have two issues, which stay separate versions.
Compare our versions to production by date, not by epiweek.
3. Each group's rows are reshaped back into `RVD_CurrentWeekTable.csv`'s raw column shape (`rvdss_client.reconstruct_raw_row`: production's `(geo_type, geo_value)` becomes a reconstructed `ReportingLaboratory` string, e.g. `on` → `"Ontario"`) so they flow through the **exact same** `normalize_table.sql` as live-scraped rows -- no second code path to maintain. Production's own `(region, bc|on|qc)` rows are dropped before reshaping, since `normalize_table.sql`'s own BC/ON/QC duplication regenerates them from the `(province, bc|on|qc)` row.

**Known limitations of this approach** (deliberate, documented tradeoffs, not bugs):

- **Full revision history is replayed**: without `issues`/`as_of`, the rvdss endpoint returns every issue of every key (about 52 per week), so the per-issue events reproduce production's revisions.
- **NULLs do not retract earlier values**: `insert_signal.sql` skips NULL values, so when a later issue blanks a value that an earlier issue reported, we keep the earlier value as current. Production returns NULL for these keys (about 64k latest keys in the 2026-10-14 parity check).
- **`*_pct_positive` rounding**: production stored the percentages scraped from the reports (1 decimal place); we recompute `positive/tests*100`, so values differ by less than 0.05pp.
- **Inherits production's own gaps**: nothing before 2015w35 (despite docs claiming 2013w36), and a likely-permanent gap for the entire Sept-2024-to-Aug-2025 season, which neither production nor the live dashboard (which only exposes the *current* season's data at any moment) has a record of -- confirmed by checking `RVD_WeeklyData.csv` live (only returns the current season, ~Aug 2025-present) and the dashboard's own archived-snapshot list (`ArchiveData.json`, only 11 entries, all from the initial June-Sept 2024 transition window).

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

Default: one set per signal (38 sets total, matching the DDL/docs signal table).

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

Source name: Something like `can_rvdss`, not just `rvdss`, to clarify that it's about Canada

Signal names: match delphi-epidata's own `rvdss` DDL/docs exactly (e.g. `sarscov2_tests`, `flu_pct_positive`, `hpiv1_positive_tests`) -- see `dags/delphi_rvdss/utils/constants.py::EXPECTED_SIGNALS` for the full list, and `docs/api/rvdss.md` in delphi-epidata for field descriptions.
