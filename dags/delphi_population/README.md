We need population data for internal purposes. Exposing the data we use internally on the API is good for two reasons:
1. reproducibility
2. other uses cases beyond just ours

There are two formats I can think of: raw populations, and regional crosswalks

### Raw populations

For each of the geographies we use, expose a time series of the total population in that geography.
This will be used internally for generating the rates scaled version of the given signal.
Many of these are available directly from the census (e.g. zip codes [are here](https://data.census.gov/table/ACSDT5Y2023.B01003?q=United+States&t=Population+Total&g=010XX00US$8600000), and are adjacent) on a yearly(ish? hard to tell there are gaps, and it goes back to 2010) basis.
[The API itself](https://www.census.gov/data/developers/data-sets/popest-popproj/popest.html).

Having sharp discontinuities in normalization isn't particularly desirable.
The alternative is to smooth the yearly data; given the large gap however, the most recent year is problematic, since suddenly the population becomes extrapolation rather than interpolation.
A way around this would be to use the population projection, another thing that the census computes.
[These projections](https://www.census.gov/data/tables/2023/demo/popproj/2023-summary-tables.html) seem to be made somewhat infrequently relative to the American Community Survey unfortunately, so they'll likely drift off as we move foreward.
Also, these projections seem to be for the total population; there may be more granular projections somewhere; ~~I would imagine they can't really do a national estimate without also doing more local ones~~ and I would imagine wrong. They have a methods section, and it doesn't take into account internal migration or patterns, apparently, even at the state level.



# TMP
wastewater notes.
COVID money problems, 300 -> 100, actually 300 -> 50, 3 labs processing instead of 18
MDHHS not ok w/delphi doing the processing, but back on b/c the vetor is out
want things functional by flu season
ideally test ready by July
actual hashing this out the week on the 16th, actually the 18th
Old version: https://github.com/micom-hub/ww_sewer_rep
Newer repo: https://github.com/cmu-delphi/MiCOM-Wastewater/tree/main/python_code_functions
