---
name: stlt-source
description: How to add or change one state or local health department source (a dashboard, feed or report) in dags/delphi_stlt_dashboards. Use whenever the task is to scrape, add, extend or fix a pipeline under projects/<state>/<source>/, or names a health department's dashboard (Power BI, Tableau, ArcGIS, Socrata, a CSV or a PDF) as something to load.
---

# Adding a state or local source

One source is one folder, `dags/delphi_stlt_dashboards/projects/<state>/<source>/`, holding `__init__.py`,
`pipeline.py` and `README.md`. The registry finds it by its path (`fiftystate/registry.py`); nothing else
needs registering. Work on branch `aj/stlt-local` or a branch cut from it.

Read before writing: `projects/ca/orange_county_respiratory/` (the shortest complete example, Power BI),
the state's `projects/<state>/README.md` if there is one, and the top of `src/fiftystate/common/schema.py`
(the output contract and why it is that way).

## 1. Look before building

Answer these first, and stop and report if an answer is bad news:

- **Is it current?** Find the newest date in the data itself, not the page's "updated" text. A source with
  nothing in the last two reporting periods is not worth a pipeline; say so and stop.
- **What does it publish?** List every series: pathogen, what is measured, unit, geography, time step,
  how far back. Read the dashboard's notes or methods page for definitions and write them down.
- **How is it served?** Find the embed, not the wrapper page.

| Platform | How to tell | Helper (`fiftystate.…`) |
|---|---|---|
| Power BI, public link | `app.powerbi.com/view?r=…` or `app.powerbigov.us/view?r=…` in an iframe | `common.powerbi_http`: `fetch_tables`, `decode_table` |
| Tableau Public | `public.tableau.com/views/<workbook>/<sheet>` | `tableau.session`: `fetch_session`, `decode_session`; `tableau.bootstrap` |
| ArcGIS | `…/FeatureServer/<n>` or a dashboard on `*.maps.arcgis.com` | `common.arcgis`: `fetch_table_pages`, `decode_table_pages` |
| Socrata | `data.<agency>.gov/d/<xxxx-xxxx>` | `common.socrata`: `fetch_paged_csv`, `decode_paged_csv` |
| A file at a fixed URL | CSV, XLSX, JSON | `common.http.fetch_bytes` |

**Power BI:** `fetch_tables(url, [])` returns only the model's schema (under `powerbi_http.SCHEMA_PART`).
List its tables and columns, then pull the tables that hold the numbers. This reads whole tables of the
report's data model and needs no browser. It returns distinct rows, at most 30,000 per table. If the
numbers exist only as measures inside visuals (no table holds them), say so before reaching for the
Playwright capture in `common.powerbi`.

**Plain HTTP only.** If a site answers scripted requests with a block page, a CAPTCHA or a login, do not
work around it: stop and report what you saw. Don't send anything identifying the user or project in
headers; `common.http._HEADERS` is what the helpers send.

## 2. The pipeline

Subclass `Pipeline` (`common/pipeline.py`) as the examples do:

- `pull_raw` returns a `RawArtifact` of the **unmodified** response bodies. They are archived, and an
  unchanged pull is skipped.
- `parse` turns those bytes into frames. `transform` is usually `return raw`.
- `to_canonical` maps frames to the canonical long schema with `long_to_canonical` or `melt_to_canonical`,
  then `finalize_canonical`.
- Set `state`, `source`, `cadence_days`, `dashboard_urls` (the public page and the embed), and
  `report_time_is_pull_time = True` unless the source gives a real publication time.
- **Fail loudly on the unknown.** If a series, column or category appears that the pipeline has no
  mapping for, raise; don't drop it silently. Upstream changes should break the run, not the data.

## 3. Names

The lake serves the source as `stlt_dash_<state>_<source>`. Name the folder `<department>_<what>`:
`orange_county_respiratory`, `san_bernardino_ili`.

**Measure names are read by machines.** Canary tags, searches and groups indicators from the name alone,
so a name off the pattern lands under "Other". The pattern is `<pathogen>[_<detail>]_<measure>_<unit>`:

- **Pathogen prefix:** `flu` (`flu_a`, `flu_b`, `flu_a_h1n1`, `flu_a_h3n2`), `covid`, `rsv`, `ili`, `cli`,
  `pic`, `all_respiratory`, `pneumonia`, `rhino`, `parainfluenza`, `hmpv`, `adenovirus`,
  `seasonal_coronavirus`. No prefix means all causes (`ed_visit_count`, `all_cause_death_count`).
- **Measure words in use:** `test_positivity`, `positive_test`, `test`, `ed_visits`, `visits`,
  `hosp_admission`, `hosp_patient` (a census), `icu_patient`, `icu_bed_occupancy`,
  `inpatient_bed_occupancy`, `death`, `wastewater`, `vaccine_dose`, `case`.
- **Unit suffix**, required by the schema: `_count`, `_pct` (0 to 100), `_rate` (per 100,000 unless the
  name says otherwise), `_ratio`, `_level` (words, in `value_text`), `_index`, `_copies_per_person`,
  `_copies_per_liter`.

Reuse an existing name when the definition matches: `grep -rhoE '"[a-z0-9_]+_(count|pct|rate|ratio|level)"' dags/delphi_stlt_dashboards/projects | sort -u`.
A new measure word or pathogen prefix also needs adding to Canary's
`src/EpidataCanary.Core/Indicators/IndicatorTags.cs` (`MeasureWords`, `Pathogen`); say so in your report
rather than editing Canary from here.

Don't name a thing more precisely than the source defines it. "Hospitalizations" that the notes define as
a share of occupied beds is `…_hosp_patient_pct`, not `…_hosp_admission_pct`.

## 4. Geography and time

- `geo_level` is one of `GEO_LEVELS` in `schema.py`. A county is `county` with its 5-digit FIPS. A
  state's own regions are `state_region` with the state's name for them. Below county is `sub_county`,
  a hospital `facility`, a treatment plant `wastewater_site`, each with the source's own label.
- **Say who is counted.** A department's "county" figure may leave out cities with their own health
  departments (Los Angeles County's leaves out Long Beach and Pasadena), or count visits to its
  facilities rather than residents. Put it in the README.
- `reference_time` is the **end** of the period: the Saturday for a week. Use `week_ending_expr`
  (`reported="start"` shifts a week-start date) or `epiweek_ending_expr` for MMWR year and week. Check a
  known week against the dashboard to be sure which the source gives.
- Drop a week still in progress (`drop_in_progress_weeks`).
- Age groups and other splits go in `stratum` (`stratum_expr(age="0-17")`); all ages is null.

## 5. Traps we have met

- **Zero may mean suppressed.** Small counts are often hidden and shown as 0, blank or "<11". Find out
  from the notes; load suppressed values as null, not 0, and record the rule.
- **Rolling windows.** Some dashboards publish only the last N weeks (Orange County: about 41). History
  then exists only in our own pulls; note it.
- **Percentages as fractions.** `_pct` is 0 to 100. Check a value against the chart before trusting.
- **Duplicates that disagree.** `drop_key_conflicts` drops rows whose key repeats with different values;
  if it drops anything, find out why and write it down.
- **Overlap with federal sources.** County ED and hospital series are often NSSP and NHSN re-served. Load
  them, and say in the README that they are not independent measurements.

## 6. README

`README.md` beside the pipeline, in the shape of the existing ones: what the source is and its link; a
table of frames, model tables or layers, canonical measures and the department's stated origin of each;
geography and time step; definitions quoted from the source's notes; then **Decisions and open
questions**, including what was left unloaded and why. Write what you verified. Mark a guess as a guess.

## 7. Schedule, and what it costs them

Every pipeline gets a schedule; a pipeline without one fails the tests. The rules, the criteria and the
table are in `docs/STLT_LOCAL_SCHEDULE.md` ("Rules", "Choosing a schedule", "Every source"). In short:

1. **Measure one pull.** After the scratch run of step 8, count the parts under
   `raw/<state>/<source>/<date>/` (one request each, plus any setup requests) and their total size. Note who
   serves them: a hosting platform, or the department's own server.
2. **Look for a cheap change check:** one small request that returns the host's modification time for the
   data itself. CKAN, Socrata and ArcGIS have one (`fiftystate/common/change.py`). Power BI and Tableau
   don't.
3. **Set `schedule` on the pipeline.** `"change_check"` if there is such a check: implement `change_token`
   with the helper, and the source is looked at every three hours and pulled only on a change. Otherwise
   `"daily"`: one pull a day. Never pull a source without a change check more often than that.
4. **Stop and ask** if one pull makes more than about 50 requests, downloads more than about 25 MB, or goes
   to a department's own web server.
5. **Add the source's row** to "Every source" in `docs/STLT_LOCAL_SCHEDULE.md`: schedule, host, requests,
   download, change check.
6. If the source says which day it updates, set `update_weekday` (0 is Monday).

## 8. Run and check

Run it without touching the shared local lake:

```bash
cd dags/delphi_stlt_dashboards && FIFTYSTATE_DATA_DIR=<a scratch dir> uv run python scripts/run_all.py --state <state> --source <source>
```

Then read the canonical Parquet under `<scratch dir>/canonical/<state>/<source>/` and check:

- every measure has rows, with the date range the dashboard shows;
- three or four values, from different series and dates, match the dashboard by eye;
- no measure is all zeros or all nulls;
- the newest `reference_time` is a completed period.

`uv run pytest tests/delphi_stlt_dashboards` must pass. Add a test only for a tricky conversion (see
`test_ca_canonical.py`); don't test the fetch with fakes.

Loading into the lake that the local API serves is `uv run tools/stlt_local.py --state <state> --source
<source>` from the repo root. It writes to `~/stlt-local` and needs the catalog started from cast-api
(`just up-stlt-local`). When several sessions are adding sources at once, leave this step to whoever is
collecting the work.

## 9. Register

A source is not done until it shows up everywhere it should. Once it is loaded into the local lake (above),
from the repo root:

```bash
uv run tools/stlt_registration.py
```

It checks, for every pipeline: a schedule, a good pull in the run log, the local API listing it, Canary's
catalog listing it, and Canary's Pipelines page listing it. It also writes every indicator name to a
fixture in the Canary checkout; then run Canary's tests (`dotnet test` there), which fail for a name Canary
can't tag. Every check must pass. When several sessions are adding sources, whoever collects the work runs
this once at the end.

## 10. Report

Finish with: what was loaded (measures, geography, dates), the schedule chosen with the measured cost of one pull, what was left out and why, anything the
source's notes leave undefined, new measure words Canary needs, the result of the registration check (or that it was left to the collector), and whether the values were checked
against the dashboard. Commit only if asked; never push.
