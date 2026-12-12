#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p data/zips logs
for m in 202401 202402 202403; do
  f="${m}-citibike-tripdata.zip"
  if ! unzip -tq "data/zips/$f" >/dev/null 2>&1; then
    curl --fail --location --retry 3 "https://s3.amazonaws.com/tripdata/$f" -o "data/zips/$f"
  fi
  unzip -tq "data/zips/$f"
done
sha256sum data/zips/*.zip | tee logs/dataset_sha256.txt
python3 preprocess.py | tee logs/preprocess.txt
