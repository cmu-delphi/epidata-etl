#
# Task commands for controlling Airflow/Astronomer and supporting infrastructure.
#

#
# vars
#
# Airflow's docker-compose file.
dcf := "docker-compose.airflow-dev.yaml"
# Astronomer's .env file. You can modify this to suit your needs, though default
# of .dev.env is suggested in most cases.
env_dir := ".env"
env_file := ".dev.env"

#
# Airflow controls
#
# Start up Airflow stack with local registry running.
start-airflow-all: start-registry touch-env
    docker compose -f {{dcf}} up airflow-init && \
    docker compose -f {{dcf}} pull && \
    docker compose -f {{dcf}} build --no-cache && \
    docker compose -f {{dcf}} up --remove-orphans -d

# Start up Airflow stack with local registry running and console logging.
start-airflow-all-debug: start-registry touch-env
    docker compose -f {{dcf}} up airflow-init && \
    docker compose -f {{dcf}} pull && \
    docker compose -f {{dcf}} build --no-cache && \
    docker compose -f {{dcf}} up --remove-orphans

# Stop Airflow stack, keep the local registry.
stop-airflow:
    docker compose -f {{dcf}} stop

# Stop Airflow stack, remove the local registry.
stop-airflow-all: stop-registry
    docker compose -f {{dcf}} stop

# Remove Airflow stack, remove the local registry.
kill-airflow-all: kill-registry
    docker compose -f {{dcf}} down

# Rebuild Airflow stack
respawn-airflow-all: kill-airflow-all start-airflow-all

# 
# Astronomer controls
#
# Start up Astronomer stack with local registry running.
start-astro-all: start-registry touch-env
    astro dev start --env {{env_dir}}/{{env_file}}

# Start up Astronomer stack with local registry running and console logging.
start-astro-all-debug: start-registry touch-env
    astro dev start --env {{env_dir}}/{{env_file}} --verbosity debug

# Stop Astronomer stack, keep the local registry.
stop-astro:
    astro dev stop

# Stop Astronomer stack, remove the local registry.
stop-astro-all: stop-registry
    astro dev stop

# Remove Astronomer stack, remove the local registry.
kill-astro-all: kill-registry
    astro dev kill

# Rebuild Astronomer stack
respawn-astro-all: kill-astro-all start-astro-all

#
# Switch between Airflow and Astronomer
#
# Switch to Airflow from Astronomer
switch-to-airflow: kill-astro-all
    docker volume prune -f
    just start-airflow-all

# Switch to Astronomer from Airflow
switch-to-astro: kill-airflow-all
    docker volume prune -f
    just start-astro-all

#
# Registry
#
# Start just the local registry.
start-registry:
    #!/usr/bin/env bash
    if docker ps | grep -i registry; then
        echo "Registry is already running."
    else
      docker run -d -p 127.0.0.1:5002:5000 --name registry registry:2
    fi

# Stop the local registry. Gets rid of built and tagged images as well, so be careful!
stop-registry:
    docker stop registry

# Remove the local registry. Gets rid of built and tagged images as well, so be careful!
kill-registry:
    docker rm -f registry


# tests
# pytest:
pytest:
    pytest tests/common --cov=dags --cov-config=pyproject.toml

#astro pytest:
astro-pytest:
    astro dev pytest --env .env/.dev.env

#
# env
#
# Create .env/.dev.env unless it already exists.
# We need this as a minimum to start up Airflow or Astronomer.
touch-env:
    #!/usr/bin/env bash
    if [ ! -f .env/.dev.env ]; then
        mkdir {{env_dir}}
        touch {{env_dir}}/{{env_file}}
        echo "{{env_dir}}/{{env_file}} created."
    else
        echo "{{env_dir}}/{{env_file}} already exists."
    fi
