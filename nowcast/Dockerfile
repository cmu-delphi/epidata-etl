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

# Gurobi version must match the token server major version.
ARG GUROBI_VERSION=11.0.3
ARG GUROBI_MAJOR=11.0
ARG GUROBI_DIR=gurobi1103

RUN curl -fsSL "https://packages.gurobi.com/${GUROBI_MAJOR}/gurobi${GUROBI_VERSION}_linux64.tar.gz" \
        -o /tmp/gurobi.tar.gz \
    && tar -xzf /tmp/gurobi.tar.gz -C /opt \
    && rm /tmp/gurobi.tar.gz

ENV GUROBI_HOME=/opt/${GUROBI_DIR}/linux64
ENV PATH="${GUROBI_HOME}/bin:${PATH}"
ENV LD_LIBRARY_PATH="${GUROBI_HOME}/lib"

RUN Rscript -e "install.packages('renv', repos = 'https://cloud.r-project.org')"

COPY renv.lock /app/renv.lock
WORKDIR /app

ENV RENV_CONFIG_INSTALL_STAGED=FALSE
RUN Rscript -e "renv::restore(library = '/usr/local/lib/R/site-library')"

# Gurobi R package is bundled with the system install, not available on CRAN.
RUN Rscript -e "install.packages(Sys.glob(file.path(Sys.getenv('GUROBI_HOME'), 'R', 'gurobi_*.tar.gz'))[1], repos = NULL)"

RUN Rscript -e "cmdstanr::install_cmdstan(cores = parallel::detectCores(), quiet = TRUE)"

COPY delphi-api-nowcasters/ /app/delphi-api-nowcasters/
COPY run_nowcast.R options.R /app/
