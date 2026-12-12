#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p logs results
BASE=${BASE:-/user/$(whoami)/n6_bike}
STREAMING_JAR=${STREAMING_JAR:-$(find "${HADOOP_HOME:?Set HADOOP_HOME}/share/hadoop/tools/lib" -name 'hadoop-streaming-*.jar' | head -1)}
for scale in sample full; do
  input=raw; [[ $scale == sample ]] && input=sample
  for job in station duration; do
    out="$BASE/output/mr_${job}_${scale}"
    hdfs dfs -rm -r -f "$out"
    { /usr/bin/time -p hadoop jar "$STREAMING_JAR" -D mapreduce.job.name="N6_${job}_${scale}" -D mapreduce.job.reduces=2 -files mr/map.py,mr/reduce.py -input "$BASE/$input" -output "$out" -mapper "python3 map.py $job" -combiner "python3 reduce.py $job combine" -reducer "python3 reduce.py $job final"; } 2>&1 | tee "logs/mr_${job}_${scale}.log"
    rm -f "results/mr_${job}_${scale}.tsv"
    hdfs dfs -getmerge "$out/part-*" "results/mr_${job}_${scale}.tsv"
  done
done
