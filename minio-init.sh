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

# Load test data. Add data you want automatically loaded to the bucket here.
# Placing something in minio/localdev/foo/bar.csv will make it available at
# s3://localdev/foo/bar.csv (or http://minio:9000/localdev/foo/bar.csv). Make
# sure to update the Justfile `load-minio-test-data` command to match this.

# Quartz-specific
current_timestamp=$(date +"%Y_%m_%d_%H_%M")
mc put /data/sample/quartz/fakequartzdata.csv minio/localdev/quartz-sars/${current_timestamp}/
mc put /data/sample/quartz/fakequartzdata.csv minio/localdev/quartz-flu/${current_timestamp}/

# Geomap-specific
for file in /data/full/geomap/*.parquet; do
    mc cp $file minio/localdev/geomap/
done
