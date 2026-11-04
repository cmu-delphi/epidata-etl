FROM rocker/r-ver:4.5.3

# Upgrade certificates to avoid eMudhra issue
RUN apt-get update && \
    apt-get install -y --only-upgrade ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# see https://rocker-project.org/images/versioned/r-ver.html
RUN apt-get update && apt-get install -y --no-install-recommends \
        libglpk-dev \
        libv8-dev \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

RUN Rscript -e "install.packages('renv', repos = 'https://cloud.r-project.org')"

COPY renv.lock /app/renv.lock
WORKDIR /app

ENV RENV_CONFIG_INSTALL_STAGED=FALSE \
    RENV_CONFIG_CACHE_ENABLED=FALSE
# renv.lock also records packages from older, larger base images. Restore only
# the runtime and test packages and their dependencies.
RUN Rscript -e "renv::restore(library = '/usr/local/lib/R/site-library', packages = c( \
        'epinowcast', 'cmdstanr', 'DelphiRF', 'quantgen', 'Rglpk', 'RPostgres', 'optparse', \
        'DBI', 'data.table', 'digest', 'dplyr', 'jsonlite', 'purrr', 'rlang', 'tidyr', \
        'pkgload', 'testthat'), prompt = FALSE)" \
    && rm -rf /root/.cache/R/renv

RUN Rscript -e "cmdstanr::install_cmdstan(cores = parallel::detectCores(), quiet = TRUE)"

COPY delphi-api-nowcasters/ /app/delphi-api-nowcasters/
COPY run_nowcast.R /app/run_nowcast.R

# Parallelism comes from NOWCAST_PARALLEL_CORES (mclapply workers). OpenBLAS
# otherwise starts one thread per node core in each worker, which exceeds the
# pod CPU limit.
ENV OPENBLAS_NUM_THREADS=1
