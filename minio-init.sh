#!/bin/sh

# Wait for MinIO server to start.
until mc alias set minio http://minio:9000 root password4321! >/dev/null 2>&1; do
    sleep 1
done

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
