# Population data

We need population data internally, mostly to turn counts into rates. Publishing what we use
on the API also makes those rates reproducible, and the data is useful on its own.

Two shapes are worth publishing: raw populations, and regional crosswalks.

## Raw populations

For each geography we use, publish a time series of total population in that geography. The
pipeline pulls these from the census ACS 5-year tables, one request per geo level, dataset, and
year, and caches each pull in S3 under a key that includes the run date, so the cache only
saves repeat requests within the same run. Zip codes, for example, come from
[table B01003](https://data.census.gov/table/ACSDT5Y2023.B01003?q=United+States&t=Population+Total&g=010XX00US$8600000).
Coverage is every ACS 5-year release from 2009 on (`cen.acs5.years`), except zip codes, which
start in 2011 (see `MISSING` in `utils/constants.py`). The pipeline writes the result as tables
in the `population` schema.

Each ACS 5-year value is already a rolling 5-year estimate rather than a single-year snapshot,
which softens year-to-year jumps somewhat. Yearly data still puts discontinuities into anything
we normalize, so smoothing it is tempting. The catch is the most recent year: with a gap at the
end, smoothing turns into extrapolation instead of interpolation.

Census [population projections](https://www.census.gov/data/tables/2023/demo/popproj/2023-summary-tables.html)
could cover that gap, but they come out far less often than the ACS, so they will drift as we
move forward. They also only cover total population, and the methods do not model internal
migration even at state level, so there are no sub-national projections to use.
