#!/bin/sh

# Wait for MinIO server to start.
sleep 10

# Configure the MinIO client.
mc alias set minio http://minio:9000 root password4321!

# Create a new bucket.
mc mb minio/localdev

# Set the bucket policy to public.
#mc anonymous set public minio/localdev

# Create a new user with access and secret keys.
mc admin user add minio localdev localdev4321!

# Assign the readwrite policy to root.
mc admin policy attach minio readwrite --user localdev

# Quartz-specific 
mc mb --ignore-existing minio/delphi-quartz-data
current_timestamp=$(date +"%Y_%m_%d_%H_%M")
mc put /data/fakequartzdata.csv minio/delphi-quartz-data/quartz-sars/${current_timestamp}/
