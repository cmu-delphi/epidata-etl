# California (CDPH)

Context shared by every California source. Source-specific context lives in
each source's own `README.md`.

## Review notes

CA data is reported **statewide** (`"California"` upstream) plus 6 **Regional
Public Health Office (RPHO) regions**. These are CDPH administrative regions,
not standard geographies; there is no county-level respiratory data.

| RPHO region | Counties | Main metros | Pop. 2025 | % of CA |
|---|---:|---|---:|---:|
| Southern California | 10 | San Diego, Riverside–San Bernardino, Orange County, Santa Barbara | 12.97M | 32.9% |
| Los Angeles | 1 | Los Angeles, Long Beach, Pasadena | 9.85M | 25.0% |
| Bay Area | 12 | San Francisco, San Jose, Oakland, Santa Rosa, Monterey | 8.43M | 21.4% |
| Central California | 11 | Fresno, Bakersfield, Stockton, Modesto | 4.55M | 11.5% |
| Greater Sierra-Sacramento | 13 | Sacramento, Chico, Yuba City | 3.01M | 7.6% |
| Rural North | 11 | Redding, Eureka | 0.66M | 1.7% |

Three regions (Southern California, Los Angeles, Bay Area) hold about 80% of
the population and drive the statewide row. Rural North is tiny (~1.7%):
its counts are often single digits or suppressed, and its rates and
percentages swing hard week to week.

## Geography details

- In canonical, `"California"` becomes `geo="ca"`, `geo_level="state"`;
  region names are kept as-is with `geo_level="state_region"`
  (e.g. `"Greater Sierra-Sacramento"`).
- Populations are the season 2025/2026 `POP` values in `rv-dashboard.csv`
  (All Ages; CDPH uses Department of Finance P-3 projections), which sum to
  the statewide 39.47M. `POP` itself is not published in canonical (see
  `respiratory_dashboard/README.md`).
- County membership, from https://www.cdph.ca.gov/Programs/RPHO (checked
  2026-10-23):
  - **Rural North:** Del Norte, Glenn, Humboldt, Lake, Lassen, Mendocino,
    Modoc, Shasta, Siskiyou, Tehama, Trinity.
  - **Greater Sierra-Sacramento:** Alpine, Amador, Butte, Colusa, El Dorado,
    Nevada, Placer, Plumas, Sacramento, Sierra, Sutter, Yolo, Yuba.
  - **Bay Area:** Alameda (incl. City of Berkeley), Contra Costa, Marin,
    Monterey, Napa, San Benito, San Francisco, San Mateo, Santa Clara,
    Santa Cruz, Solano, Sonoma.
  - **Central California:** Calaveras, Fresno, Kern, Kings, Madera, Mariposa,
    Merced, San Joaquin, Stanislaus, Tulare, Tuolumne.
  - **Southern California:** Imperial, Inyo, Mono, Orange, Riverside,
    San Bernardino, San Diego, San Luis Obispo, Santa Barbara, Ventura.
  - **Los Angeles:** Los Angeles County (incl. the cities of Long Beach and
    Pasadena, which run their own health departments).
- Main metros are descriptive, not CDPH labels.
- What CDPH publishes and how to reach it, including datasets we don't
  scrape: `notes/scraping-investigations/california.md`.
