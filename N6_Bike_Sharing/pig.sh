#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
BASE=${BASE:-/user/$(whoami)/n6_bike}
mkdir -p logs results
hdfs dfs -rm -r -f "$BASE/output/pig_top20"
pig -x mapreduce -t LimitOptimizer -param BASE="$BASE" routes.pig 2>&1 | tee logs/pig.log
rm -f results/pig_top20.tsv
hdfs dfs -getmerge "$BASE/output/pig_top20/part-*" results/pig_top20.tsv
