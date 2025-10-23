#
# Task commands for controlling Astronomer and supporting infrastructure.
#

#
# vars
#
# Astronomer's .env file. You can modify this to suit your needs, though default
# of .dev.env is suggested in most cases.
env_dir := ".env"
env_file := ".dev.env"

#
# Astronomer controls
#
# Start up Astronomer stack with local registry running.
start-astro-all: start-registry touch-env
    astro dev start --env {{env_dir}}/{{env_file}}
    just load-minio-test-data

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
respawn-astro-all: kill-astro-all
    docker volume prune -f
    just start-astro-all

# Resource limited version
start-astro-all-limits: start-registry touch-env
    mv docker-compose.override.yml docker-compose.override.orig.yml
    mv docker-compose.override-compose-limits.yml docker-compose.override.yml
    -astro dev start --env {{env_dir}}/{{env_file}}
    mv docker-compose.override.yml docker-compose.override-compose-limits.yml
    mv docker-compose.override.orig.yml docker-compose.override.yml

respawn-astro-all-limits: kill-astro-all
    docker volume prune -f
    just start-astro-all-limits

#
# Registry
#
# Start just the local registry.
start-registry:
    #!/usr/bin/env bash
    if docker ps | grep -i registry; then
        echo "Registry is already running."
    elif docker ps -a | grep -i registry; then
        docker start registry
    else
        docker run -d -p 127.0.0.1:5002:5000 --name registry registry:2
    fi

# Stop the local registry. Gets rid of built and tagged images as well, so be careful!
stop-registry:
    docker stop registry

# Remove the local registry. Gets rid of built and tagged images as well, so be careful!
kill-registry:
    docker rm -f registry

#
# Minio
#
# Places test data in the Minio bucket. Auto runs on Astro start.
load-minio-test-data:
    #!/usr/bin/env bash
    # Quartz-specific
    current_timestamp=$(date +"%Y_%m_%d_%H_%M")
    aws s3 cp tests/data/sample/quartz/fakequartzdata.csv s3://localdev/quartz-sars/${current_timestamp}/
    aws s3 cp tests/data/sample/quartz/fakequartzdata.csv s3://localdev/quartz-flu/${current_timestamp}/
    # Geomap-specific
    for file in tests/data/full/geomap/*.parquet; do
        aws s3 cp $file s3://localdev/geomap/
    done
    # Versioning NSSP-specific
    for file in tests/data/full/nssp/*.csv.gz; do
        aws s3 cp $file s3://localdev/nssp/
    done

# Clear existing bucket. Not always needed, but sometimes handy.
clear-minio-test-data:
    #!/usr/bin/env bash
    aws s3 rm "s3://localdev" --recursive

# Use use this to reload the bucket without restarting the stack.
reload-minio-test-data:
    #!/usr/bin/env bash
    just clear-minio-test-data
    just load-minio-test-data

#
# Troubleshooting
#
# There's a bug in WSL that has something to do with the permissions of the temp
# directories Just uses to run its commands. This is a workaround:
# https://github.com/casey/just/issues/2702
wsl-fix:
    sudo mount -o remount,exec /run/user/$(id -u)

#
# Testing
#
# Run tests with host machine's pytest.
pytest:
    pytest tests/common --cov=dags --cov-config=pyproject.toml --cov-report=term-missing

# Run pytest with Astronomer.
astro-pytest:
    astro dev pytest --env .env/.dev.env

#
# Environment variables
#
# Setup .env/.dev.env with decent development defaults, if it doesn't already exist.
touch-env:
    #!/usr/bin/env bash
    if [ ! -f {{env_dir}}/{{env_file}} ]; then
        mkdir {{env_dir}}
        touch {{env_dir}}/{{env_file}}
        echo "AWS_ENDPOINT_URL=http://airflow-demo-minio-1:9000" >> {{env_dir}}/{{env_file}}
        echo "AWS_ACCESS_KEY_ID=localdev" >> {{env_dir}}/{{env_file}}
        echo "AWS_SECRET_ACCESS_KEY=localdev4321!" >> {{env_dir}}/{{env_file}}
        echo "AWS_S3_BUCKET=localdev" >> {{env_dir}}/{{env_file}}
        echo "QUARTZ_STASH_S3_BUCKET=localdev" >> {{env_dir}}/{{env_file}}
        echo "RUNTIME_ENVIRONMENT=local" >> {{env_dir}}/{{env_file}}
        echo "{{env_dir}}/{{env_file}} created."
    else
        echo "{{env_dir}}/{{env_file}} already exists."
    fi

# Reload airflow_settings.yaml while Airflow is running.
reload-settings-yaml:
    astro dev object import
