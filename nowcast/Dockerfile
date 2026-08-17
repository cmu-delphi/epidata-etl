FROM rocker/tidyverse:4.5.3
# see https://rocker-project.org/images/versioned/r-ver.html
RUN apt-get update && apt-get install -y --no-install-recommends \
        libglpk-dev \
        libv8-dev \
        libpq-dev \
        curl \
        unzip \
    && curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o /tmp/awscliv2.zip \
    && unzip -q /tmp/awscliv2.zip -d /tmp \
    && /tmp/aws/install \
    && rm -rf /tmp/awscliv2.zip /tmp/aws \
    && rm -rf /var/lib/apt/lists/*

RUN Rscript -e "install.packages('renv', repos = 'https://cloud.r-project.org')"

COPY renv.lock /app/renv.lock
WORKDIR /app

ENV RENV_CONFIG_INSTALL_STAGED=FALSE
RUN Rscript -e "renv::restore(library = '/usr/local/lib/R/site-library')"

RUN Rscript -e "cmdstanr::install_cmdstan(cores = parallel::detectCores(), quiet = TRUE)"

COPY delphi-api-nowcasters/ /app/delphi-api-nowcasters/
COPY run_nowcast.R options.R /app/
