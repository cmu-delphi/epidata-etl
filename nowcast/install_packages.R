# Bootstrap script for generating renv.lock.
# Run from the nowcast/ directory using the same base image as the Dockerfile:
#   docker run --rm -it -v "$(pwd):/app" -w /app rocker/r-ver:4.5.3 Rscript install_packages.R
# then commit the updated renv.lock.

system("apt-get update -qq && apt-get install -y --no-install-recommends libglpk-dev libv8-dev libpq-dev")

install.packages("renv", repos = "https://cloud.r-project.org")

Sys.setenv(RENV_CONFIG_CACHE_ENABLED = "FALSE")
options(
  renv.config.install.staged = FALSE,
  renv.config.cache.enabled = FALSE,
  repos = c(
    epinowcast = "https://epinowcast.r-universe.dev",
    stan = "https://stan-dev.r-universe.dev",
    CRAN = "https://packagemanager.posit.co/cran/__linux__/noble/latest"
  )
)

lib <- "/usr/local/lib/R/site-library"

pkgs <- c(
  "epinowcast", "cmdstanr", "RPostgres", "Rglpk", "optparse",
  # delphiNowcasters imports, run_nowcast.R, and tests
  "DBI", "data.table", "digest", "dplyr", "jsonlite", "purrr", "rlang", "tidyr",
  "pkgload", "testthat"
)
renv::install(pkgs, library = lib)

# GitHub-only packages
gh_pkgs <- c("ryantibs/quantgen/quantgen")
renv::install(gh_pkgs, library = lib)

renv::install("cmu-delphi/DelphiRF@dev", library = lib)

all_installed <- rownames(installed.packages(lib.loc = lib))
renv::snapshot(
  lockfile  = "/app/renv.lock",
  library   = lib,
  packages  = all_installed,
  prompt    = FALSE,
  force     = TRUE
)
