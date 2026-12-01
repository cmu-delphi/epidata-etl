# the dockerfile version needs to match the runtime version available in the astro deployment options
# refer to https://www.astronomer.io/docs/astro/runtime-release-notes/ to see which airflow version the docker image corresponses
FROM astrocrpublic.azurecr.io/runtime:3.4-1

# DuckDB extensions for the DuckLake, installed at build time so workers need no internet at run time.
RUN python -c "import duckdb; con = duckdb.connect(); [con.execute(f'INSTALL {e}') for e in ('ducklake', 'postgres', 'httpfs')]"
