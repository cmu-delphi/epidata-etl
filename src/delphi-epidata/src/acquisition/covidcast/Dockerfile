# A Dockerfile for acquisition. This is not specific enough, but a good starting point.
FROM python:3.8

# Add system dependencies.
RUN apt-get update && apt-get install -y \
    libopenblas-dev \
    build-essential

# Set the working directory.
WORKDIR /

# Create directory structure.
RUN mkdir -p delphi/epidata/acquisition/covidcast && \
    mkdir -p delphi/epidata/common && \
    mkdir -p delphi/operations && \
    mkdir -p delphi/utils && \
    mkdir -p delphi/epidata/client && \
    mkdir -p delphi/epidata/maintenance

# Copy files.
COPY . delphi/epidata/acquisition/covidcast
COPY covidcast_row.py delphi/epidata/common
COPY secrets.py delphi/operations
COPY utils /delphi/utils
COPY covidcast_meta_cache_updater.py delphi/epidata/maintenance
COPY delphi_epidata.py delphi/epidata/client
COPY requirements.txt .

# Install the requirements.
RUN pip install -r requirements.txt

# Run the application.
CMD ["echo", "noop"]
