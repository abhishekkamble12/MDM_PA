# N6 Bike Sharing Demand — Execution Screenshot Guide

**Group:** 9 | **Category:** NON-CE | **Problem Statement:** N6 — Bike Sharing Demand

Run these commands in order on the Hadoop/Pig/Hive environment from the `N6_Bike_Sharing/` directory.

## 1. Environment & Dataset Evidence

```bash
# Hadoop, Pig, Hive, and Python versions
hadoop version | head -n 2
pig -version | head -n 2
hive --version | head -n 2
python3 --version

# Running Hadoop services
jps

# Three downloaded datasets
ls -lh data/zips/
cat logs/dataset_sha256.txt

# Data preprocessing and record counts
python3 preprocess.py | tee logs/preprocess.txt
head -n 10 results/station_normalization_audit.tsv
```

## 2. HDFS Evidence

```bash
# Upload data, set custom block size (32 MB), and test replication
bash hdfs.sh

# HDFS directories
hdfs dfs -ls -R /user/$(whoami)/n6_bike

# Default vs custom block size
hdfs getconf -confKey dfs.blocksize
cat logs/block_size.txt

# Replication changes
cat logs/replication.txt

# HDFS fsck health check
tail -n 25 logs/fsck_final.txt
```

## 3. MapReduce (Python Hadoop Streaming) Evidence

```bash
# Run both MapReduce jobs on sample and full datasets
bash mapreduce.sh

# Execution timings and counters (sample vs full)
grep -E "real |N6|Map input|Map output|Combine|Reduce input|Reduce output" logs/mr_station_sample.log
grep -E "real |N6|Map input|Map output|Combine|Reduce input|Reduce output" logs/mr_station_full.log
grep -E "real |N6|Map input|Map output|Combine|Reduce input|Reduce output" logs/mr_duration_sample.log
grep -E "real |N6|Map input|Map output|Combine|Reduce input|Reduce output" logs/mr_duration_full.log
```

## 4. Apache Pig Evidence

```bash
# Run Pig script
bash pig.sh

# Pig successful execution summary
tail -n 20 logs/pig.log

# Pig top 20 start-end station pairs
cat results/pig_top20.tsv
```

## 5. Apache Hive Evidence

```bash
# Run Hive DDL and analytical queries
bash hive.sh

# Database and table listing
beeline -u "$HIVE_JDBC_URL" -e "USE n6_bike; SHOW TABLES;"

# External table verification (raw_trips)
beeline -u "$HIVE_JDBC_URL" -e "USE n6_bike; DESCRIBE FORMATTED raw_trips;" | grep -E "Table Type|Location"

# Managed table verification (stations - must show MANAGED_TABLE)
beeline -u "$HIVE_JDBC_URL" -e "USE n6_bike; DESCRIBE FORMATTED stations;" | grep -E "Table Type|transactional|InputFormat"

# Parquet/ORC storage verification
beeline -u "$HIVE_JDBC_URL" -e "USE n6_bike; DESCRIBE FORMATTED trips;" | grep -E "Table Type|InputFormat|Partition"

# Monthly partitions
beeline -u "$HIVE_JDBC_URL" -e "USE n6_bike; SHOW PARTITIONS trips;"
```

## 6. Analytical Outputs & Automated Validation

```bash
# Top 20 stations (Hive JOIN + GROUP BY)
cat results/top_stations.tsv

# Member vs casual demand
cat results/rider_summary.tsv

# Weekday peak demand
grep "^weekday" results/hourly.tsv

# Ride duration distribution
cat results/durations.tsv

# Corrected station imbalance (top 10 losses and top 10 gains)
head -n 10 results/flows.tsv
tail -n 10 results/flows.tsv

# Weekly demand ranking (sample)
head -n 20 results/weekly.tsv

# Regenerate charts and run automated validation
python3 charts.py
python3 validate.py
```
