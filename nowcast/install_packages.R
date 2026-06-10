# Bootstrap script for generating renv.lock.
# Run from the docker/nowcast_R/ directory using the same base image as the Dockerfile:
#   docker run --rm -it -v "$(pwd):/app" -w /app rocker/tidyverse:4.5.3 Rscript install_packages.R
# then commit the updated renv.lock.

install.packages("renv", repos = "https://cloud.r-project.org")

options(
  renv.config.install.staged = FALSE,
  repos = c(
    epinowcast = "https://epinowcast.r-universe.dev",
    stan = "https://stan-dev.r-universe.dev",
    CRAN = "https://packagemanager.posit.co/cran/__linux__/noble/latest"
  )
)

renv::init(bare = TRUE)
pkgs <- c("epinowcast", "cmdstanr", "RPostgres")
renv::install(pkgs)
renv::snapshot(packages = pkgs)
