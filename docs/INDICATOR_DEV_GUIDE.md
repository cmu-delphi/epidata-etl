# Pipeline Development Manual


## A step-by-step guide to writing a pipeline

## Introduction

This document provides a comprehensive guide on how to write a data pipeline in Python for the Delphi group.
It focuses on various aspects of building a pipeline, including ingestion, transformation, and storage.
This document assumes basic knowledge of Python and a familiarity with Delphi’s data processing practices.
Throughout the manual, we will use various python libraries to demonstrate how to build a data pipeline that can handle large volumes of data efficiently.
We will also discuss best practices for building reliable, scalable, and maintainable data pipelines.

### Related documents:

The [README for `epidata-etl` repository](https://github.com/cmu-delphi/epidata-etl/blob/development/README.md) gives an overview of the repo, how to set up the Airflow/Astronomer dev environment, and introductory information on using Airflow.

The [`epidata-etl` repo wiki](https://github.com/cmu-delphi/epidata-etl/wiki) covers adjacent topics, such as data patching, deploying, glossary, etc.

The [new indicator analysis guide](https://github.com/cmu-delphi/epidata-etl/blob/development/dags/_template/INDICATOR_ANALYSIS_GUIDE.md) is meant for indicator stakeholders to reference when making indicator design decisions.
Design decisions include what geolevels to aggregate to, smoother choice, transformation choice, etc.

[Adding new API endpoints](https://cmu-delphi.github.io/delphi-epidata/new_endpoint_tutorial.html) (of which COVIDcast is a single example).

Most new data sources will be added as indicators within the main endpoint (called COVIDcast up to 2024-06-28).
In rare cases, it may be preferable to add a dedicated endpoint for a new indicator.
This would mainly be done if the format of the new data weren't compatible with the format used by the main endpoint, for example, if an indicator reports the same signal for many demographic groups, or if the reported geographic levels are nonstandard in some way.

[Versioning](https://github.com/cmu-delphi/epidata-etl/wiki/Versioning-Usage-and-Internals)is the system used to compress data that has a long history that doesn't change that much.
For example, the JHU CSSE indicator occasionally had revisions that could go back far in time, which meant that we needed to output all reference dates every day.
Revisions didn't impact every location or reference date at a time, which meant that every issue would contain many values that were exactly the same as values issued the previous day.
Versioning removes those duplicates.

[Backfill ordering](BACKFILL_ORDERING.md) explains how backfill DAGs keep pipeline runs in `report_ts_nominal` order, and what `run_queue` does not guarantee.

[Indicator debugging guide](https://docs.google.com/document/d/1vaNgQ2cDrMvAg0FbSurbCemF9WqZVrirPpWEK0RdATQ/edit): somewhat out-of-date but might still be useful


## Basic steps of an indicator

This is the general extract-transform-load procedure used by all indicators (also [available in the wiki](https://github.com/cmu-delphi/epidata-etl/wiki#workflow)):

1. Extract data from the source and save to disk on our side.
   * This could be via an [API query](https://github.com/cmu-delphi/covidcast-indicators/blob/fe39ebb1f8baa76670eb665d1dc99376ddfd3010/nssp/delphi_nssp/pull.py#L30), scraping a website, [an SFTP](https://github.com/cmu-delphi/covidcast-indicators/blob/fe39ebb1f8baa76670eb665d1dc99376ddfd3010/changehc/delphi_changehc/download_ftp_files.py#L19) or S3 dropbox, an email attachment, etc.
   * Save to S3 for long-term storage of raw versioned data.
   * Note: with very large datasets that are already stored on a Delphi system (e.g. our FTP server), we don't want to copy it over to S3.
   In that case, we can pull data directly into the database.
2. Load the source data from S3 and process to extract one or more time-series signals.
   * A signal includes a value (required), and optionally standard deviation (data-dependent) and sample size (data-dependent) for each region for each unit of time (a day or an epidemiological week "epiweek").
3. Aggregate each signal to all possible standard higher geographic levels.
   * For example, we generate data at the state level by combining data at the county level.
4. Save each signal output to the database using a fixed format.
5. Use the versioning procedure to compare today's output with a cached version of what's currently in the API.
   * This converts dense output to a diff and reduces the size of each update.

Adding a new indicator typically means implementing steps 1-4.
Step 5 is implemented in a [set of versioning functions](https://github.com/cmu-delphi/epidata-etl/blob/development/dags/common/task_groups/versioning.py).

## Step 0: Keep revision history (important!)

If the data provider doesn’t provide or it is unclear if they provide historical versions of the data, immediately set up a script (bash, Python, etc) to automatically (e.g. cron) download the data every day and save locally with versioning.

This step has a few goals:

1. Determine if the data is revised over time
2. Understand the revision behavior in detail
3. If the data is revised, we want to save all possible versions, even before our pipeline is fully up

The data should be saved in _raw_ form – do not do any processing.
Our own processing (cleaning, aggregation, normalization, etc) of the data may change as the pipeline code develops and doing any processing up front could make the historical data incompatible with the final procedure.

Check back in a couple weeks to compare data versions for revisions.


## Step 1: Exploratory Analysis

> Note: Keep notes and any code that you use for exploration!
> They will be helpful for later steps.

The goal for exploratory analysis is to decide how the dataset does and does not fit our needs.
This information will be used in the [indicator documentation](https://cmu-delphi.github.io/delphi-epidata/api/covidcast_signals.html) and will warn us about potential difficulties in the pipeline, so this should be done thoroughly!
Your goal is to become an expert on the ins and outs of the data source.

While some of this process might have been done already (i.e. it was already decided that the data is useful), it is still important to understand the properties of the dataset.
The main objective during this stage is to understand what the dataset looks like in its raw format, and create a basic roadmap to accomplish all later setup tasks.
This will be done in conjunction with the Indicator Analyst/s (currently [@RoniRos](https://www.github.com/RoniRos) and @nmdefries[https://www.github.com/nmdefries]).
We expect to have a series of meetings where we talk over the results of the exploratory analysis, and decide on what processing we want to do on our end.

The [correlations notebook](https://github.com/cmu-delphi/epidata-etl/tree/development/signal-analysis/signal_analysis) will be useful as a starting point.

**What we want to establish:**

* Data fields that correspond to signals we want to report
* Reporting lag and schedule
* Backfill behavior
* Sample size
* Georesolution
* Limitations

Jupyter notebooks work particularly well for exploratory analysis but feel free to use whatever IDE/methodology works best for you.
Some of this analysis may be useful during statistical review later, so save your code!

The goal is to figure out the design and how to handle any issues before getting into the details of implementation.

### Fetching the data

Download the data in whatever format suits you.
A one-off manual download is fine.
Don’t worry too much about productionizing the data-fetching step at this point.
(Although any code you write can be used later.)

Also check to see whether the data is coming from an existing source, e.g. NSSP and NCHS are accessed the same way, so when adding NSSP, we could reuse the API key and only needed to lightly modify the API calls for the new dataset.

#### Loading data

Reading from a local file:

```{python}
import pandas as pd
df = pd.read_csv('/Users/username/Downloads/test_file.csv')
```
Fetching from Socrata:

```{python}
import os
from sodapy import Socrata
token = os.environ.get("SODAPY_APPTOKEN")
client = Socrata("data.cdc.gov", token)
results = client.get("rdmq-nq56", limit=10**10)
df = pd.DataFrame.from_records(results, coerce_float=True)
```

### Detailed questions to answer

At this stage we want to answer the questions below (and any others that seem relevant) and consider how we might use the data before we determine that the source should become a pipeline.

> Please discuss the "answers" to these questions with the indicator analysts or stakeholder.
> This information is needed to make design decisions.

* What raw signals are available in the data?
   * If the raw signals aren’t useful themselves, what useful signals could we create from these?
   * If there are multiple potential signals, are there any known pros/cons of each one?
* Are the signals available across different geographies? Can values be [meaningfully compared](https://cmu-delphi.github.io/delphi-epidata/api/covidcast-signals/google-symptoms.html#limitations) between locations?
* What geographies might be included that are not standard?
   * For example, some data sources report NYC as separate from New York State.
   * Others require special handling: D.C. and territories (Puerto Rico, Guam, U.S. Virgin Islands).
   * ! Sampling site, facility, or other data-specific or proprietary geographic division
* What is the sample size?
* How often is data missing?
   * For privacy, some sources only report when sample size is above a certain threshold
   * Missingness due to reporting pattern (e.g. no weekend reports)?
   * Is it feasible to [interpolate missing values](https://github.com/cmu-delphi/covidcast-indicators/issues/1539)?
* Are there any aberrant values that don’t make sense? e.g. negative counts, out of range percentages, “manual” missingness codes (9999, -9999, etc)
* Does the data source revise their data? How often? By how much? Is the revision meaningful, or an artifact of data processing methods?
   * See raw data saved in [Step 0](#step-0-keep-revision-history-important)
* What is the reporting schedule of the data?
* What order of magnitude is the signal? (If it’s _very_ small or _very_ large, [this issue on how rounding is done](https://github.com/cmu-delphi/covidcast-indicators/issues/1945) needs to be addressed first)
* How is the data processed by the data source? E.g. normalization, censoring values with small sample sizes, censoring values associated with low-population areas, smoothing, adding jitter, etc.
  * For any issues that come up, consider now if we’ve seen them before in another dataset and, if so, how we handled it. Is there code around that we can reuse?


## Step 2: Pipeline Code

Now that we know the substance and dimensions of our data, we can start planning the pipeline code.

To set up the development environment, see the [README](https://github.com/cmu-delphi/epidata-etl/blob/development/README.md).

### Development

To get started, Delphi has a [basic code template](https://github.com/cmu-delphi/epidata-etl/tree/development/docs/templates) that you should copy into a new directory in the [`epidata-etl` repo's](https://github.com/cmu-delphi/epidata-etl/) `dags` directory.
It can also be helpful to read through other indicators, especially if they share a data source, host (BigQuery, Socrata, etc), or format.

Generally, indicators have:

* `<sourcename>_asset.py`: Triggers runs by polling the source.
  Fetches data from the source and saves it to S3 for archiving and later use.
* `<sourcename>_backfill_asset.py`: Fetches versioned data as needed for patching.
* `<sourcename>_pipeline.py`: The bulk of the processing.
  Fetches the data from S3, does basic processing in the ingest step (e.g. drop unnecessary columns).
  Do custom geo handling (e.g. finding and reporting DC as a state).
  Advanced processing (e.g. smoothing, geoaggregation) also happens here but heavily uses premade tools for both procedures (see [`docs/SMOOTHING.md`](SMOOTHING.md) for the smoothing macros).
* `utils/constants.py`: Lists of geos to produce, signals to produce, dataset ids, data source URL, etc.

Your code should be _extensively_ commented! Especially note sections where you took an unusual approach (make sure to say why and consider briefly discussing alternate approaches that were discarded or could be useful in the future).

#### Development environment

For local runs, the Justfile’s targets will help you get set up.
Check the README for details.

#### Testing

Check the README for details.

#### Dealing with dates

We keep track of two different date fields for each dataset. The first field is called "reference value" (field name `time_value`) and tracks the date that a value is reported _for_, that is, when the event happened. The second field is called "issue date" or "version" (field name `issue`) and tracks when a value was recorded, not when it happened.

For example, flu test positivity of 80% for a reference date of Jan 1 and an issue date of Jan 5 means that _on_ Jan 1, the test positivity rate was 80%. But we only received and recorded the value on Jan 5, 4 days later (AKA a lag of 4 days).

It's important to track issue date because many data sources are revised over time, and reported values can change substantially between issues.

#### Dealing with data-types

* Often problem encountered prior to geomapper
   * Problems that can arise and how to address them
* Basic conversion

TODO: A list of assumptions that the server makes about various columns would be helpful.
E.g. which geo values are allowed, should every valid date be present in some way, etc

#### Dealing with geos

In an ideal case, the data exists at one of our [already covered geos](https://cmu-delphi.github.io/delphi-epidata/api/covidcast_geography.html):

* Zip code
* FIPS (state+county codes, string leftpadded to 5 digits with 0)
* MSA (metro statistical area, int)
* HRR (hospital referral region, int)
* State: state_code (string, leftpadded to 2 digits with 0) or state_id (string)
* HHS ([Department of Health and Human Services-defined regions](https://www.hhs.gov/about/agencies/iea/regional-offices/index.html))
* Nation

If you want to map from one of these to a higher level, the [geomapper(https://github.com/cmu-delphi/epidata-etl/wiki/Geomapping-Documentation) utility covers most cases.
Here's a brief example of generic aggregating, from county or state any non-state, non-county geotype (so HHS, MSA, national, etc):

```{python}
from dags.common.operators.geomap_operator import GeomapOperator
geomap_task = GeomapOperator(
    task_id=task_id,
    conn_id=PG_CONN_ID,
    rate_like=True,
    missing_fill_ave=True,
    from_table_name=from_table_name,
    to_table_name=to_table_name,
    from_code="state_abbr" if from_code == "state" else "county",
    to_code=to_code,
    data_col=signal,
    group_by_cols=["date"],
    from_geo_col="geo_value",
    crosswalk_version_id=CROSSWALK_VERSION,
)
```

This example is taken from [`google-symptoms`](https://github.com/cmu-delphi/epidata-etl/blob/b08c082eb371d79a5735947ba4ae92b80efb0c34/dags/delphi_google_symptoms/google_symptoms.py#L238); more documentation can be found in the geomapper utility.

#### Naming

Discuss source and indicator names with the indicator analysts or stakeholder.
[Naming guidelines are in the `epidata-etl` wiki](https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator).

#### Implement a Missing Value code system

The column is described [here](https://cmu-delphi.github.io/delphi-epidata/api/missing_codes.html).

TODO Is this discontinued in Airflow ETL system?

TODO: need to get the date range where backfill can be done using airflow
For dates where we have previously saved from step 0, we can easily patch the data through the backfill_dags.

For dates where data has already been saved from Step 0, patching can be done via the `source_backfill_asset` DAG. Trigger it with the desired date range through the Airflow UI.
More detail is [available in the wiki](https://github.com/cmu-delphi/epidata-etl/wiki/Data-patching-with-airflow-backfill).

<img width="896" height="754" alt="Image" src="https://github.com/user-attachments/assets/51ef5e1d-2759-4109-9a67-16c1583cf5b4" />

TODO: needs to be updated, but not sure how new versioning system is going to integrate exactly.

Acquisition in `delphi-epidata` includes [code that allow files in this issue-specific structure](https://github.com/cmu-delphi/delphi-epidata/blob/694d89ad763fa85bd644e1f64552c9bc85f688ef/src/acquisition/covidcast/csv_to_database.py#L43C32-L43C61) to be added to the database. This output format is designed to match the `issue`-type acquisition format. The issue-specific mode is triggered with the flag `specific_issue_date`. [A Cronicle job](https://cronicle-prod-01.delphi.cmu.edu/#Schedule?sub=edit_event&id=elh59ynwobf) has already been set up to call acquisition using the flag; please use it to load patches into the database.

Sometimes source data is already versioned, and to reconstruct an issue we simply need to filter the source data to include only values that would have been available on that issue day. If we receive data drops directly, we can filter by the file creation date instead.

However, it is not always possible to reconstruct issues; many datasets aren't versioned by the provider. If a source has no revisions (for example, `google-symptoms`), then we can guess which dates of data would have been available that issue day based on the normal lag of the source. For example, `google-symptoms` normally has a lag of 4 days, i.e. "today" the most recent data we see in the source data is from 4 days ago. So to reconstruct data for issue 2024-01-10, we just need to report data with a `time_value` (reference date) from 2024-01-06 and earlier. (How much earlier depends on the behavior we normally expect from the indicator code; if we normally report 2 weeks of data, filter to 2024-01-06 - 14 days through 2024-01-06.)

Some datasets, such as those on healthdata.gov, provide metadata indicating when certain rows were updated.

In other cases (such as datasetes that both have revisions _and_ don't track revisions), please discuss with the indicator stakeholder and consider [what you know about how the data works](#step-1-exploratory-analysis).

### Statistical review

The data produced by the new indicator needs to be sanity-checked.
Think of this as doing [exploratory data analysis](#step-1-exploratory-analysis) again, but on the pipeline _output_.
Some of this does overlap with work done in Step 1, but should be revisited following our processing of the data.
Aspects of this investigation will be useful to include in the signal documentation.

The analysis doesn't need to be formatted as a report, but should be all in one place, viewable by all Delphi members, and in a format that makes it easy to comment on.
Some good options are the GitHub issue originally requesting the data source and the GitHub pull request adding the indicator.

There is not a formal process for this, and you're free to do whatever you think is reasonable and sufficient.
A thorough analysis would cover the following topics:

* Run the [correlations notebook](https://github.com/cmu-delphi/epidata-etl/tree/development/signal-analysis/signal_analysis) ([example output](https://cmu-delphi.github.io/covidcast/R-notebooks/signal_correlations.html#)).
   * This helps evaluate the potential value of the signals for modeling.
   * Choropleths give another way to plot the data to look for weird patterns.
   * Good starting point for further analyses.
* Compare the new signals against pre-existing relevant signals
   * For signals that are ostensibly measuring the same thing, this helps us see issues and benefits of one versus the other and how well they agree (e.g. [JHU cases vs USAFacts cases](https://github.com/cmu-delphi/covidcast-indicators/issues/991)).
   * For signals that we expect to be related, we should see correlations of the right sign and magnitude.
* Plot all signals over time.
   * (unlikely) Do we need to do any interpolation?
   * (unlikely) Think about if we should do any filtering/cleaning, e.g. [low sample size](https://github.com/cmu-delphi/covidcast-indicators/issues/1513#issuecomment-1036326474) in covid tests causing high variability in test positivity rate.
* Plot all signals for all geos over time and space (via choropleth).
   * Look for anomalies, missing geos, missing-not-at-random values, etc.
   * Verify that DC and any territories are being handled as expected.
* Think about [limitations](https://cmu-delphi.github.io/delphi-epidata/api/covidcast-signals/jhu-csse.html#limitations), gotchas, and lag and backfill characteristics.

[Example analysis 1](https://github.com/cmu-delphi/covidcast-indicators/pull/1495#issuecomment-1039477646), [example analysis 2](https://github.com/cmu-delphi/covidcast-indicators/issues/367#issuecomment-717415555).

Once the analysis is complete, review it with the indicator analysts or the stakeholder (usually the original requestor of the data source).

### Documentation

The [documentation site](https://cmu-delphi.github.io/delphi-epidata/) ([code here](https://github.com/cmu-delphi/delphi-epidata/tree/628e9655144934f3903c133b6713df4d4fcc613e/docs)) stores long-term long-form documentation pages for each indicator, including those that are inactive.
Talk to [@nmdefries](https://www.github.com/nmdefries) and [@JavierMtzRdz](https://www.github.com/JavierMtzRdz) for details.

Active and new indicators go in the [Main Endpoint -> Data Sources and Signals](https://cmu-delphi.github.io/delphi-epidata/api/covidcast_signals.html) section ([code here](https://github.com/cmu-delphi/delphi-epidata/tree/628e9655144934f3903c133b6713df4d4fcc613e/docs/api/covidcast-signals)).
A [template doc page](https://github.com/cmu-delphi/delphi-epidata/blob/628e9655144934f3903c133b6713df4d4fcc613e/docs/api/covidcast-signals/_source-template.md) is available in the same directory.

An indicator documentation page should contain as much detail (including technical detail) as possible.
The following fields are required:

* Description of the data source and data collection methods
* Links to the data source (organization and specific dataset(s) used)
* Links to any data source documentation you referenced
* List of signal names, descriptions, with start dates
* Prose description of how signals are calculated
* Specific math showing how signals are calculated, if unusual or complex or you like equations
* How smoothing is done, if any
* Known limitations of the data source and the final signals
* Missingness characteristics, especially if the data is missing with a pattern (on weekends, specific states, etc)
* Lag and revision characteristics
* Licensing information

and anything else that changes how users would use or interpret the data, impacts the usability of the signal, may be difficult to discover, recommended usecases, is unusual, any gotchas about the data or the data processing approach, etc.
_More detail is better!_

At the time that you're writing the documentation, _you_ are the expert on the data source and the indicator.
Making the documentation thorough and clear will make the data maximally usable for future users, and will make maintenance for Delphi easier.

(For similar reasons, comment your code extensively!)

To incorporate indicator information into EpiPortal and EpiVis, the new source and indicators need to be added to the signal spreadsheet (hosted in Google Drive). Talk to [@RoniRos](https://www.github.com/RoniRos) for details.

## Step 3: Deploying

An [overview of deploying is in the `epidata-etl` wiki](https://github.com/cmu-delphi/epidata-etl/wiki/Deploy-development-branch-Workflow-for-Epidata-ETL).
