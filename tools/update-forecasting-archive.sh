#!/bin/bash

cd nssp_raw_data || exit 1
dir1="prod_etl_bucket_nssp"
dir2="prod_etl_bucket_nssp_github"
# Make directories
mkdir -p "$dir1"
mkdir -p "$dir2"
# Get Socrata data
aws --profile delphi-etl-production s3 cp --recursive s3://delphi-data-ops-s3-production/nssp/ "$dir1"
# Get Github data
aws --profile delphi-etl-production s3 cp --recursive s3://delphi-data-ops-s3-production/nssp_github/ "$dir2"
# Rename and copy all files prod_bucket/**/pull_data_*.csv.gz to nssp_joined/**/socrata_*.csv.gz
# If subdirectories do not exist, create them.
mkdir -p nssp_joined
for file in "$dir1"/**/pull_data_*; do
    base=$(basename "$file")
    dir=$(dirname "$file" | sed "s|$dir1|nssp_joined|")
    mkdir -p "$dir"
    new_name=${base/pull_data_/socrata_}
    cp "$file" "$dir/$new_name"
done
# Similar thing with github files.
for file in "$dir2"/**/pull_data_*; do
    base=$(basename "$file")
    dir=$(dirname "$file" | sed "s|$dir2|nssp_joined|")
    mkdir -p "$dir"
    new_name=${base/pull_data_/github_}
    cp "$file" "$dir/$new_name"
done
# Any parquet files should be converted to csv.gz files.
for file in "$dir2"/**/pull_data_*.parquet; do
    base=$(basename "$file" .parquet)
    dir=$(dirname "$file" | sed "s|$dir2|nssp_joined|")
    mkdir -p "$dir"
    new_name=${base/pull_data_/github_}.csv.gz
    echo "Converting $file to $dir/$new_name"
    # Convert parquet to csv.gz using polars
    uv run --with polars python -c "import polars as pl; df = pl.read_parquet('$file').to_pandas().to_csv('$dir/$new_name', index=False, compression='gzip')"
done