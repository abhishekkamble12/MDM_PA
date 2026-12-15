#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p logs
BASE=${BASE:-/user/$(whoami)/n6_bike}
hdfs dfs -mkdir -p "$BASE/raw" "$BASE/sample" "$BASE/output" "$BASE/warehouse"
hdfs dfs -D dfs.blocksize=33554432 -D dfs.replication=1 -put -f data/full/*.tsv "$BASE/raw/"
hdfs dfs -put -f data/sample/*.tsv "$BASE/sample/"
hdfs dfs -ls -R "$BASE" | tee logs/hdfs_ls.txt
{ echo "default_dfs_blocksize=$(hdfs getconf -confKey dfs.blocksize)"; hdfs dfs -stat '%n %b %o %r' "$BASE/raw/*"; } | tee logs/block_size.txt
# Demonstrate a replication metadata change. On one node, replication 2 is under-replicated; restore 1.
hdfs dfs -setrep 2 "$BASE/raw/202401.tsv" | tee logs/replication.txt
hdfs dfs -stat '%n %r' "$BASE/raw/202401.tsv" | tee -a logs/replication.txt
hdfs fsck "$BASE/raw" -files -blocks -locations | tee logs/fsck_rep2.txt
hdfs dfs -setrep 1 "$BASE/raw/202401.tsv" | tee -a logs/replication.txt
hdfs dfs -stat '%n %r' "$BASE/raw/202401.tsv" | tee -a logs/replication.txt
hdfs fsck "$BASE" -files -blocks -locations | tee logs/fsck_final.txt
