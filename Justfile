# TODO: #127 Refactor Justfile for eventual inclusion in a new public version of this repo.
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

# Restart Astronomer stack.
restart-astro:
    astro dev restart --env {{env_dir}}/{{env_file}}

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
    if [ ! -f {{env_dir}}/{{env_file}} ]; then
        mkdir {{env_dir}}
        touch {{env_dir}}/{{env_file}}
        echo "{{env_dir}}/{{env_file}} created."
    else
        echo "{{env_dir}}/{{env_file}} already exists."
    fi

#
# POSSIBLY USEFUL THINGS
#
# Sync Airflow environment variables from an Astro deployment.
#
# Use case:
#   Use Astro's Enviroment Manager attached to a specific deployment to house
#   environment variables that can then be synced to a local .env file.
#
# Prerequisites:
#   - Access to the Astro deployment.
#   - Astro CLI installed and configured, logged in, etc.
#
# Method:
#   - Create a backup directory for the local env file if it doesn't exist.
#   - Back up the current local env file into the backup directory.
#   - Create and/or purge temp env file in the local env directory.
#   - Create and/or purge sync file in the local env directory.
#   - cat local env file into the temp env file.
#   - Purge the local env file to make room for upcoming synced contents.
#   - Sync environment variables from Astro deployment to the sync file.
#   - sort the temp file and the sync file into the purged env file, keeping the
#     unique keys and values from the sync file along with the original local
#     env file contents.
env_sync_file := ".astro-sync.env"
env_temp_file := env_file+".temp"
astro_dev_deployment_id := "cmazfmtt237wo01og94mlsega"
sync-env:
    #!/usr/bin/env bash
    # Sync environment variables from Astro deployment to local file.
    #
    # Back up the current local .env file.
    #
    date=$(date -u +%Y-%m-%d_T%H-%M-%S_%Z)
    if [ -f {{env_dir}}/{{env_file}} ]; then
        # Check if the backup directory exists, if not create it.
        if [ ! -d {{env_dir}}/backup ]; then
            mkdir {{env_dir}}/backup
            echo "Backup directory {{env_dir}}/backup created."
        fi
        cp {{env_dir}}/{{env_file}} {{env_dir}}/backup/{{env_file}}.$date.bak
        echo "Backed up {{env_dir}}/{{env_file}} to {{env_dir}}/backup/{{env_file}}.$date.bak"
    else
        echo "{{env_dir}}/{{env_file}} does not exist, skipping backup."
    fi
    #
    # Create temp file if it doesn't exist.
    #
    if [ ! -f {{env_dir}}/{{env_temp_file}} ]; then
        touch {{env_dir}}/{{env_temp_file}}
        echo "{{env_dir}}/{{env_temp_file}} created."
    else
        echo "{{env_dir}}/{{env_temp_file}} already exists."
    fi
    #
    # Purge temp file.
    #
    cat /dev/null > {{env_dir}}/{{env_temp_file}}
    echo "{{env_dir}}/{{env_temp_file}} purged."
    #
    # Create sync file if it doesn't exist.
    #
    if [ ! -f {{env_dir}}/{{ env_sync_file}} ]; then
        mkdir {{env_dir}}
        touch {{env_dir}}/{{env_sync_file}}
        echo "{{env_dir}}/{{env_sync_file}} created."
    else
        echo "{{env_dir}}/{{env_sync_file}} already exists."
    fi
    #
    # Purge sync file.
    #
    cat /dev/null > {{env_dir}}/{{env_sync_file}}
    echo "{{env_dir}}/{{env_sync_file}} purged."
    #
    # Cat local env file into temp file.
    #
    if [ -f {{env_dir}}/{{env_file}} ]; then
        cat {{env_dir}}/{{env_file}} > {{env_dir}}/{{env_temp_file}}
        echo "Copied {{env_dir}}/{{env_file}} to {{env_dir}}/{{env_temp_file}}."
    else
        echo "{{env_dir}}/{{env_file}} does not exist, skipping copy."
    fi
    #
    # Purge the local env file to make room for sorted contents.
    #
    cat /dev/null > {{env_dir}}/{{env_file}}
    echo "{{env_dir}}/{{env_file}} purged."
    #
    # Sync environment variables from Astro deployment to sync file.
    #
    astro deployment variable list \
      --deployment-id {{astro_dev_deployment_id}} \
      --env ./{{env_dir}}/{{env_sync_file}} \
      --save
    #
    # sort the temp env file and the sync file into the purged local env file,
    # writing new contents containing original keys and values along with the
    # unique keys and values from the sync file.
    #
    sort -u -t '=' -k 1,1 {{env_dir}}/{{env_sync_file}} {{env_dir}}/{{env_temp_file}} > {{env_dir}}/{{env_file}}
