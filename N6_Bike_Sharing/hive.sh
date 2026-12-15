#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
BASE=${BASE:-/user/$(whoami)/n6_bike}
mkdir -p logs results
# Defaults to Hive CLI; use beeline with HIVE_JDBC_URL when HiveServer2 is configured.
cli=(hive)
if [[ -n ${HIVE_JDBC_URL:-} ]]; then cli=(beeline -u "$HIVE_JDBC_URL"); fi
for f in hive_tables hive_queries; do
  "${cli[@]}" --hivevar BASE="$BASE" < "$f.sql" 2>&1 | tee "logs/$f.log"
done
for d in top_stations hourly rider_summary durations flows weekly quality hive_top20; do
  rm -f "results/$d.tsv"
  hdfs dfs -getmerge "$BASE/output/$d" "results/$d.tsv"
done
