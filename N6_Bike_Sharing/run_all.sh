#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

TS=$(date +%Y%m%d_%H%M%S)
BACKUP_DIR="backups/$TS"
mkdir -p "$BACKUP_DIR" logs results charts

if compgen -G "results/*" > /dev/null; then
  mkdir -p "$BACKUP_DIR/results"
  cp -r results/* "$BACKUP_DIR/results/" || true
fi
if compgen -G "logs/*" > /dev/null; then
  mkdir -p "$BACKUP_DIR/logs"
  cp -r logs/* "$BACKUP_DIR/logs/" || true
fi
echo "Backed up previous results and logs to $BACKUP_DIR"

echo "=== 1. Checking Datasets & Preprocessing ==="
mkdir -p data/zips
for m in 202401 202402 202403; do
  if [[ ! -f "data/zips/${m}-citibike-tripdata.zip" ]]; then
    curl -fL "https://s3.amazonaws.com/tripdata/${m}-citibike-tripdata.csv.zip" -o "data/zips/${m}-citibike-tripdata.zip"
  fi
done
python3 preprocess.py | tee logs/preprocess.txt

echo "=== 2. HDFS Upload, Block Size & Replication Verification ==="
bash hdfs.sh

echo "=== 3. MapReduce (Python Hadoop Streaming: Sample & Full) ==="
bash mapreduce.sh

echo "=== 4. Apache Pig Route Analysis ==="
bash pig.sh

echo "=== 5. Apache Hive Tables & Analytical Queries ==="
bash hive.sh

echo "=== 6. Regenerating Charts ==="
python3 charts.py | tee logs/charts.log

echo "=== 7. Running 14-Point Automated Validation ==="
python3 validate.py | tee logs/validate.log

echo "=== 8. Generating Final PDF Report ==="
python3 report.py | tee logs/report.log

echo "=== ALL PIPELINE STEPS COMPLETED AND VALIDATED ==="
