# delphi_nwss_wval

Ingests the CDC Wastewater Viral Activity Level (WVAL) dataset ([atcp-73re](https://data.cdc.gov/Public-Health-Surveillance/CDC-Wastewater-Viral-Activity-Level-for-SARS-CoV-2/atcp-73re/about_data)).
Each Friday CDC republishes the full weekly history of site-level WVAL for SARS-CoV-2, Influenza A, and RSV.
The source key is `(site, week_end, pathogen_target)`.

## Files

- `nwss_wval_socrata_asset.py` — polls Socrata, writes `nwss_wval/<date>/wval_<ts>.csv.gz` to S3, emits `CONST.ASSET`.
- `nwss_wval_backfill_asset.py` — re-emits asset events for existing S3 files.
- `nwss_wval_pipeline.py` — consumes `CONST.ASSET`: loads the raw file, parses it into a long table (`parse_wval_table.sql`) and an aux table (`parse_aux_data.sql`), geomaps, and versions both into `nwss_wval_versioned.main` and `nwss_wval_versioned.aux_data`.
- `utils/constants.py` — dataset id, pathogen-to-signal map, table and versioning schemas, geomap settings.
- `utils/nwss_wval_tasks.py` — `nwss_wval_geomapping` (builds the run's sewershed crosswalk and all aggregates) and `validate_sewershed_coverage`.

## Output

`main`: one row per `(signal, geo_type, geo_value, fill_method, week_end)`.

| signal | geos | method |
|---|---|---|
| `<disease>_wval` | sewershed | the WVAL of the site |
| `<disease>_wval_msa_pop_weighted` | msa, hsa_nci, state, nation, hhs, census_region, census_division | weighted mean of clipped site values, `fill_method = 'ave'` |
| `<disease>_wval_median` | state, nation | median, `fill_method = 'source'` |

Disease names come from `delphi_nwss`.
Sewershed `geo_value` is the site id without the `ID:` prefix, so it joins to the `delphi_nwss` sewershed geo_value.

`aux_data`: one row per WVAL row, keyed `(signal, geo_value, time_value)`, with `state_territory`, `counties_served`, `population_served`, `source`, `date_included_in_wval`, and `wval_category` (the CDC level of the site, lowercase).

## Geomapping

`include/sql/nwss_wval/build_sewershed_pairs.sql` builds a `_pairs` table for each run.

- Counties of a site: the FIPS in `geomap.nwss_sewershed_crosswalk` (built by `delphi_nwss`, only read here) whose name WVAL `counties_served` lists, in any state.
  WVAL names alone fail for counties across a state line; the `delphi_nwss` union alone keeps a few wrong counties.
- Sewershed weights: the `population_served` of each WVAL row times the census share of the site in the target.
  They change with `time_value` and `signal`, so those columns are in the pairs table and join through `crosswalk_keys` in the common geomap SQL.

`_wval_msa_pop_weighted`, all with the common rate-like, average-filled geomap:

0. `clip_sewershed_values.sql` clips each sewershed value at the cap of its period.
   A period starts on each CDC baseline reset (`BASELINE_RESETS`: covid Apr 1 and Oct 1, flu and RSV Aug 1), when CDC recalculates the full history.
   The cap is the `CAP_QUANTILE` (p99) of all sewershed values of the signal before the period starts.
   A period that starts less than one year after the first value takes the next cap; with less than one year of data there is no clipping.
   A few sites report values up to 1e21, and one of them would control a pop-weighted mean.
   The `_wval` site rows and `_wval_median` use the unclipped values.
1. sewershed -> msa and sewershed -> hsa_nci. State does not use hsa_nci.
2. sewershed -> msa_state piece -> state. Pieces are weighted by census population, so msas that cross state lines do not mix states.
3. state -> nation, hhs, census_region, census_division.

`_wval_median` (`median_by_state.sql`):

- state: median of every site whose home state or one of whose counties is in the state, so a site that crosses a state line counts in each state.
- nation: median of the state medians, territories included.

Non-metro counties are in the crosswalk's per-state `900xx` pseudo-msas.
83 counties have no hsa_nci (all of PR, plus 02063, 02066, 02158, 46102, 51019); their share of a sewershed's weight goes to no hsa_nci.
A site with no kept county goes to a `state_only_<state>` piece in its home state, so it counts in state and above but in no msa or hsa_nci.
That covers a NULL `counties_served`, names that match nothing, and jurisdictions with no counties in the crosswalk (GU, VI, AS, MP, ...).
The piece weighs the largest `population_served` of each of its sites, summed; this weight is static, like the census piece weights.
GU and VI are not in the pop-weighted nation, because the state -> nation pairs do not have them.
`validate_sewershed_coverage` fails if a site has no piece at all, or if its listed names match nothing in a jurisdiction that has counties.
