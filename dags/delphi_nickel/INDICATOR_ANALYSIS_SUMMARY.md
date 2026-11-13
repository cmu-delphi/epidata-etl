# Design choices for Nickel EMR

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
The raw data comes in through an FTP from Nickel EMR in parquet files.
The format of this data is determined by the queries that we write that manipulate line-level EMR data.
We provide the queries to Nickel EMR to run on a rolling basis in their Airflow system.
Copies of the queries are in the `dags/delphi_nickel/queries` directory.

Currently, we extract daily encounters across many different encountertypes with patients mapped to influenza, RSV, and COVID-19 using diagnosis codes and labratory results.
This data is also split by age group.
We also calculate positive lab tests.

Line-level data includes information about medical encounters (continuous periods of medical care, e.g. one hospital stay, one doctor visit), lab tests, billing information, anonymized patient information, provider information via NPI number (does not include all providers. May at some point need to supplement from public sources), prescription information + fills, diagnoses, procedures, and more.

Currently this source only reports indicators related to influenza, RSV, and covid.
Because our queries can manipulate line-level data, we can create arbitrary indicators, e.g. for new pathogens or for new symptoms.
HOWEVER, creating new signals over the same underlying observations releases more information about whether a given individual is included or not in this dataset, and increases the total differential privacy privacy budget (increases the risk of re-identification).
So adding new signals should be done fairly rarely and only after we are quite sure of the definition we want to use.

#### Encounter query

We calculate the number of total medical encounters (due to all causes), and number of medical encounters due to RSV, COVID, and influenza.
These are grouped by Delphi encountertype (inpatient, outpatient, ED) and age group.
For each virus, we calculate encounters _directly_ attributed to that virus (by diagnoses + positive lab tests).
We also calculate ILI as encounters presumed to be due to flu, i.e. when fever is present along with (cough OR sore throat).

Each patient is counted only once per Delphi encountertype per day, even if they actually had multiple encounters of that type on that day.
For example, Tom goes to a family doctor, then two urgent care appointments (all outpatient) all on Jan 1.
He is also admitted to the hospital (inpatient).
So on Jan 1, Tom is counted once for `delphi_OP` and once for `delphi_IP`.

Medical encounters are attributed to a given virus if they had a diagnosis _or_ positive lab test for the relevant virus up to 2 weeks before or 2 weeks after the encounter happened or they were admitted, _even if the diagnosis was in a different setting (inpatient, ambulatory, etc) or associated with a different encounter for that patient_.
We use the 2 week time frame because these viral illnesses tend to be symptomatic for that long, and we don't know if a diagnosis or positive lab test is catching the illness at the beginning or end of the period.

Patients are counted in the denominator on the date that they were admitted or the date that the encounter happened.
(Due to missingness issues, we `coalesce` the two fields.)

We also create age groupings ('<1', '1-4', '5-17', '18-49', '50-64', '65+') using patient birthdays.
The '<1' age group can't be reported alone since all patient birthdays are reported as Jan 1.
That makes the '<1' group tiny with wide CIs at the beginning of each calendar year.
Instead, the two youngest groups, '<1' and '1-4', are combined into a single group '0-4' in the `normalize` step of the pipeline.

#### Lab query

We calculate number of total tests run for a given virus (RSV, COVID, and influenza), and the number of positive test results.

Test type (i.e. which viruses are being tested for) is indicated by LOINC code.
We chose LOINCs to include based on an analysis of the lab tests table.
For each virus (RSV, flu, covid), we queried the lab results table and counted the number of times distinct LOINCs were used when the lab description included the virus name.
That is, we did a regex string search on the lab description and lab name fields, looking for terms like "RSV", "syncytial", "covid", "Sars-COV-2", "coronavirus", etc.

We kept each of the common (frequency > \~10 within some date range) LOINCs if another source agreed the test indicated by the listed LOINC was for a virus of interest.
We excluded antibody tests (IgG, etc) since these can indicate current or previous (within the last x months) infection.

Panel tests, where multiple viruses are tested for together, are difficult to handle.
For flu panels (looking at flu A and flu B), sometimes we split panel tests (if subtests have different LOINCs) and count them as two separate tests, and sometimes we collapse them (if subtests have the same LOINC and we can't differentiate the virus subtype).
All other panel tests (flu + covid, flu + rsv) were dropped because either they generate subtests with their own LOINCs (which will thus show up anyway) or results by virus were indistinguishable.

TODO are we deduplicating?

### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

We are allowed to publish any _aggregate_ metrics.
Choice of and whether to use thresholds and censoring, geolevels, etc are up to us.
Aggregated data can be released to the public.

Although our generated indicators are not particularly sensitive, since the underlying data is line-level, we will be applying differential privacy to the indicators.

### Values

<!--
What columns are available (names, meaning, data types)?
Which do we want to mirror, and back up but not mirror?
What are the units of the raw data?
Which units to we want to keep vs transform (e.g. fractions to percents)?
-->

Columns output by our SQL queries:

| Column | Data Type | Meaning |
| -------- | -------- | -------- |
| state | string | two letter state abbreviation
| zip | int | 5 digit zip
| encounterype | string | two letter encountertype, a table of encountertypes will be provided below
| reference_date | date | date of encounters in question
| total_encounters | int | overall encounters for the keys above
| flu1 | int | encounters that have a positive Influenza diagnosis or lab result
| resp_symp | int | encounters with a diagnosis of fever AND (cough OR sore throat)
| rsv | int | encounters that have a positive RSV diagnosis or lab result
| covid | int | encounters that have a positive COVID-19 diagnosis or lab result

| Encountertype code | Meaning |
| -------- | -------- |
| delphi_IP | Inpatient encounters. Constructed using any encounters with the code "IP" (inpatient)
| delphi_OP | Outpatient encounters. Constructed using any encounters with the codes "AV" (ambulatory visit), "TH" (telehealth), or "OA" (other ambulatory)
| delphi_ED | ED encounters.

From these fields, we want to calculate and publish:

- percent of patient encounters due to each virus category (flu1, resp_symp, etc)
- percent of lab tests positive for each virus category

TODO: "percent of _lab tests_"? I think we switched to counting patients from the lab records, but check

We also want to _save but not publish_ counts for individual Nickel EMR encountertypes (so TH alone, OA, ED, etc).

#### Missingness and bias

Encountertype is often unavailable, with observations being reported with `NULL` and `Other` encountertype.
We have attempted to re-label them without much luck.
We assume the `NULL` and `Other` codes are catchalls for any data that either doesn't fit into any of the current buckets or is missing an encountertype overall (i.e. no one ever attempted to label the record).
There's a strong relationship between `NULL` and `Other` encountertype frequency, and location (state) of care.
Our guess is that facilities code encountertypes differently (and more generally code _encounters_ differently) so that encountertype is difficult to guess after the fact.

Nickel EMR folks have said that when they get the data, some encountertypes are already filled in, and that they also attempt to fill in any `NULL` encountertypes if the type of care was obvious.

TODO what should we do when a given location has 0 counts (leading to a NAN percentage)?
Options are: report a NULL/NA value with a sample size of 0.
Or just note it in documentation.
We actually know in this case that there were actually 0 (reportable) observations for that location-date combo, it's not unknown.

#### Unused data

The line-level data incldues (many) additional encountertypes that we are not using.
The most potentially useful of these are:

- "OA" = Other ambulatory.
Nickel EMR folks don't know how this differs from AV.
It's likely that the meaning varies by reporting facility.
- "OS" = Observational stay.
Unclear what this means.
If this is overnight observation in the ED, it should be combined (in a non-duplicative way) with ED (because it's a form of overnight ED) and/or IP (because it is sometimes used when the patient should be admitted but an inpatient beds is not yet available).

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

Yes, we want to publish standard error for each percentage field.
To obscure market share, we will add +- 20% noise (drawn from uniform distribution) to standard errors.

TODO how to reuse noise added to standard errors?

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->
Each reported value covers a single day.
Data is published weekly, immediately after the revisions are loaded into their system (we've heard Thursday night, but this may change).

TODO look at revision behavior.
We expect revisions to happen often and for fairly old reference dates, since the data is reported by medical facilities (although not through claims).

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

Data is available at the zip level (aggregated by our SQL queries from line-level data).
County labels are also available, but they're provided as full names (e.g. "Los Angeles County").
Our geoaggregation setup doesn't handle full county names at the moment, and they tend to be messy, so we'll start with zip and map to other geolevels as needed.

We want all normal geolevels (as long as they meet quality, sample size, etc criteria).
No new geotypes need to be added to the geomapper.

Reported locations are not necessarily where the care happened.
Since encounter data and facility information is anonymized, actual location of care is not available.
We guess the location of the encounter from provider information, using (in order of preference) "primary" provider, "attending" provider, "admitting", and "performing".
From whichever provider is available first, we take the zip code of their registered work address, as given in the provided NPI address table.

The work address can be different than the physical location where the care happened.
For example, if a provider works for a private practice that is contracted by a hospital.
In this case, the provider might also rotate between multiple sites.

The NPI address table also doesn't contain all providers.
Maybe 30% of NPIs in the encounters table are missing from the NPI address table.
NPI information is publicly available so we could theoretically supplement with outside information.

Some patients have home zipcode and home state provided.
Since care is likely to be outside of their zip code, we use this as a secondary source of location information.

### Privacy and censoring

<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

We will apply differential privacy to this source.
DP noise (Laplacian noise with parameters `location = 0`, `scale = delta/epsilon`, `epsilon = 4`, `delta = 1`) will be added to county level numerator (positive) counts only.

We don't want to censor strictly on sample size, and we don't need to -- DP guarantees are independent of sample size.
However, DP will add a lot of noise to low-sample size observations, enough that in some cases they may be essentially all noise.

TODO how/when do we decide that a given location is too low-count/too variable to report?
We don't want to keep low-signal data, or locations that disappoint users (i.e. data was less useful than expected).
Roni would like an automated tool, or generally a systemic approach.
And when do we want to give up on entire location vs on a season.

**For now** process all locations, regardless of sample size.
TODO After we have the pipeline working locally, we will plot all/most locations and judge by eye which have too much noise to report publicly.
We will be doing something similar with Sleepcycle that may inform our choices here.

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
-->

We want to report 7dav in addition to daily data.
In some cases when daily data is not releasable in certain locations due to quality, sample size, etc concerns, we may want to release only 7dav.

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

- Apply differential privacy to positive counts (numerator) at county level only.
	- Important: let noised values be outside [0, n] where n is the sample size (denominator)
- Then aggregate county counts data (denominators, noised numerators) to higher geo levels
	- For aggregation, sum counts (don't average percentages)
- Then calculate percentages
- Then threshold resulting values to [0, 100]
- Then calculate standard errors using aggregated, noised values
- Add +- 20% noise to standard errors

TODO where does 7dav go in? Want to sum counts or average percentages?

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

We'll have one set per virus-query type (so, e.g. flu-encounter, flu-lab, covid-encounter, ...).

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

TODO

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

TODO
