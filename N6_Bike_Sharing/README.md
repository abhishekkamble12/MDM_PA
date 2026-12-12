# N6 — Citi Bike demand and station rebalancing

## Scope and status
This is an implementation package, not a completed experimental submission. Run on your own Hadoop/Pig/Hive setup to produce genuine query output, counters, screenshots and the final report. NYC January–March 2024 was selected; use all CSV members of all three archives. The dataset is not bundled. No results or timings are fabricated.

## Prerequisites
Linux or WSL2 Ubuntu; Hadoop running in pseudo-distributed mode (HDFS and YARN); Pig configured to use Hadoop; Hive CLI or HiveServer2/metastore initialized; Python 3.9+ with system timezone data, curl, unzip and GNU time. A legacy isolated course environment using Hadoop 2.10.x, Pig 0.17, Hive 2.3.x and Java 8 is one possible compatibility starting point; this exact stack has not been validated here. Use your instructor's working versions if available. Do not expose old course services to the public internet. Do not reformat an existing NameNode. Allow several GB free disk, preferably 25 GB or more; use WSL's Linux filesystem, not /mnt/c, for data and HDFS. Keep Hadoop/YARN services running for all tasks. Use the same shell and HDFS username throughout. If your setup has HiveServer2 rather than CLI, set `HIVE_JDBC_URL` and configure credentials as appropriate.

## Run in order
```bash
cd N6_Bike_Sharing
chmod +x *.sh
export HADOOP_HOME=/path/to/your/hadoop
# Check your existing setup:
hadoop version; hdfs dfs -ls /; yarn node -list; pig -version; hive --version
# Only if your configured services are not running:
# start-dfs.sh; start-yarn.sh
# Create your HDFS home if it does not already exist (may require admin permissions):
hdfs dfs -mkdir -p /user/$(whoami)
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
./download.sh
./hdfs.sh
./mapreduce.sh
./pig.sh
./hive.sh
python3 charts.py | tee logs/findings.txt
python3 report.py
```
If internet is unavailable in WSL, manually download the three ZIPs into `data/zips/` using the official URLs below; the download script reuses valid ZIPs. If Hadoop worker nodes are remote, they must have Python 3 available. If you change BASE, export it before all steps. Hive uses database `n6_bike` and rebuilds tables in it; do not use an existing database of that name containing unrelated data. Scripts overwrite project-specific data/results on rerun; preserve previous logs/screenshots if required. For a single-node cluster, the replication change to 2 is a metadata demonstration only: it cannot create a second replica on the same DataNode. Restore replication 1; use two or more DataNodes if the instructor needs actual replicated copies.

## Dataset / citation
Citi Bike. *Citi Bike System Data: NYC trip histories, January–March 2024*. https://citibikenyc.com/system-data. Archive links:
- https://s3.amazonaws.com/tripdata/202401-citibike-tripdata.csv.zip
- https://s3.amazonaws.com/tripdata/202402-citibike-tripdata.csv.zip
- https://s3.amazonaws.com/tripdata/202403-citibike-tripdata.csv.zip
Record the actual download date. `logs/dataset_sha256.txt` records checksums. All times are NYC local wall-clock time; timezone-aware duration uses America/New_York and millisecond precision. March crosses the spring DST change; unusual nonexistent timestamps are not separately flagged. Input archives are assumed not to contain duplicate ride IDs; verify if necessary. Partition is start calendar month (not archive name). Invalid schema rows are counted during preprocessing, invalid durations separately in Pig/Hive/MR. Missing station IDs do not invalidate rider/time analyses; station-specific metrics omit missing IDs. Station names are representative labels grouped by stable station ID. Sample is approximately 1% using deterministic ride-ID hash selection, not the first N records.

## Evidence / screenshots
Save genuine screenshots (PNG/JPG) into a `screenshots` directory; prefix by step number. Include:
1. Hadoop, Pig, Hive versions, HDFS/YARN services (and optionally web UIs).
2. ZIP files, preprocessing logs with counts and sample counts.
3. HDFS directory listing, block size, replication before/after, fsck block locations and final status.
4. MapReduce job submission, completion and counters for each of four jobs. `logs/mr_*` contain wall-clock time (`real` seconds) and counters. YARN UI can show job IDs and counters. Record Map input records, Map output records, Reduce input records, Reduce output records and elapsed seconds. Compare same job sample vs full, not different jobs. Distinguish input records from valid accepted records; do not assert linear speedup.
5. Pig script and output: `cat results/pig_top20.tsv`.
6. Hive table definitions and partitions; query output for each answer (TSV in `results/`).
7. Charts and final interpretations; show screenshots from your actual environment.

## Requirement mapping
HDFS: raw, sample, output, warehouse directories; 32 MiB upload block size (check logs against configured default), `setrep` 2 then 1, fsck. MapReduce: station count and duration average by local hour/rider, both with combiners (sum/count, not average-of-averages) and custom counters. Pig: LOAD, FOREACH, FILTER, GROUP, ORDER, LIMIT; built-in LOWER, MAX, COUNT and FLATTEN. Hive: external TSV `raw_trips`, managed partitioned Parquet `trips`, managed ORC `stations`, explicit join/group/count, CASE and rank. Visualization: five charts sourced from Hive TSV output. Scale: each MR job runs sample first and full second. Hive `trips` uses valid rides 1–1440 minutes inclusive.

## Results and answers
- Q1: `top_stations.tsv` — station ID, representative name, count. Top 20 departures. Cross-check counts against `mr_station_full.tsv` for station IDs.
- Q2: `rider_summary.tsv` — rider type, trip count, average minutes. `hourly.tsv` — day category, hour, member and casual counts. Compare each segment's shape and shares; weekday vs weekend totals are not directly comparable without dividing by number of days.
- Q3: use weekday hourly counts; morning 06–11 and evening 15–21 are declared search windows. Peak is the maximum observed count within each window, not assumed to be 8 AM or 5 PM. `logs/findings.txt` reports observed peaks.
- Q4: `durations.tsv` — bins [1,5), [5,10), [10,20), [20,30), [30,60), [60,1440] minutes. Report counts/shares and describe the distribution; do not call unequal-width bars a continuous histogram.
- Q5: `flows.tsv` — station ID, name, starts, ends, starts minus ends. Positive = net bike loss, negative = net gain. Move bikes from negative to positive stations, prioritizing nearby locations and the upcoming peak. Historical net counts do not identify real-time inventory, dock capacity or unmet demand. Validate capacity and bike availability before dispatch, and use daily/peak-hour imbalance plus distance to size transfers. Unknown endpoints and rides crossing period boundaries can affect the net total. Do not treat three-month cumulative imbalance as a truck load.
- `weekly.tsv` — Monday week start, station ID, name, departures, within-week rank (ties share rank). Boundary weeks can be partial.
- `quality.tsv` — month, normalized input rows, valid duration rows, missing start, missing end (missing counts are before duration filter).
- `mr_duration_full.tsv` — hour|rider, weighted mean minutes, trip count. `pig_top20.tsv` — start ID, end ID, start name, end name, trip count.

## Final submission
Run `report.py` after all analytics; it builds a PDF with actual Hive/Pig results, timing and available screenshots. Edit the group details and verify the output before submission. Submit the PDF, source code and genuine screenshots. The generated PDF is a starting report and requires faculty/group details and your own validation.
