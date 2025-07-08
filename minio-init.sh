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

# Load test data (see Justfile load-minio-test-data for a hot reload command).
# Loop over every folder in /data/test_data and upload all the files in the
# folder to the bucket using folder as prefix.
# E.g. if the folder is /data/test_data/foo/bar.csv, the file will be available
# at s3://localdev/foo/bar.csv (or http://minio:9000/localdev/foo/bar.csv).
for folder in /data/*; do
    folder_name=$(basename "$folder")
    for file in $folder/*; do
        mc cp "$file" "minio/localdev/$folder_name/$(basename "$file")"
    done
done

# Quartz-specific
current_timestamp=$(date +"%Y_%m_%d_%H_%M")
mc put /data/quartz/fakequartzdata.csv minio/localdev/quartz-sars/${current_timestamp}/
