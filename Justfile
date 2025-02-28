#
# Task commands for controlling Airflow/Astronomer and supporting infrastructure.
#

#
# Airflow controls
#
# Start up Airflow stack with local registry running.
start-airflow-all: start-registry touch-env
    docker compose up airflow-init && \
    docker compose pull && \
    docker compose build --no-cache && \
    docker compose up --remove-orphans -d

# Start up Airflow stack with local registry running and console logging.
start-airflow-all-debug: start-registry touch-env
    docker compose up airflow-init && \
    docker compose pull && \
    docker compose build --no-cache && \
    docker compose up --remove-orphans

# Stop Airflow stack, keep the local registry.
stop-airflow:
    docker compose down

# Stop Airflow stack, remove the local registry.
stop-airflow-all: stop-registry
    docker compose down

# 
# Astronomer controls
#
# Start up Astronomer stack with local registry running.
start-astronomer-all: start-registry touch-env

# Start up Astronomer stack with local registry running and console logging.
start-astronomer-all-debug: start-registry touch-env

# Stop Astronomer stack, keep the local registry.
stop-astronomer:
    astro dev stop

# Stop Astronomer stack, remove the local registry.
stop-astronomer-all: stop-registry
    astro dev stop

#
# Registry
#
# Start just the local registry.
start-registry:
    #!/usr/bin/env bash
    if docker ps | grep -i registry; then
        echo "Registry is already running."
    else
      docker rm -f registry
      docker run -d -p 127.0.0.1:5002:5000 --name registry registry:2
    fi

# Stop the local registry. Gets rid of built and tagged images as well, so be careful!
stop-registry:
    docker stop registry

#
# env
#
# Create .env unless one already exists.
touch-env:
    #!/usr/bin/env bash
    if [ ! -f .env ]; then
        touch .env
        echo ".env file created."
    else
        echo ".env file already exists."
    fi
