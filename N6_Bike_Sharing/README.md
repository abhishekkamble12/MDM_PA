# N6 — Bike Sharing Demand (Citi Bike NYC, Jan–Mar 2024)

**Group:** 9 | **Category:** NON-CE | **Problem Statement:** N6 — Bike Sharing Demand

| Student Name | PRN |
|---|---|
| Jarad Atharv Bhagvat | 202301070004 |
| Machale Suraj Satish | 202301070018 |
| Abhishek Kamble | 202301070020 |
| Golait Rajiv | 202301070022 |

## Pipeline Overview

- `preprocess.py`: Streams the 3 monthly Citi Bike NYC zip archives (`202401`, `202402`, `202403`), normalizes trailing-zero-truncated station IDs as strings (e.g. `6948.1` -> `6948.10`), writes `results/station_normalization_audit.tsv`, and outputs headerless TSVs to `data/full/` and 1% `blake2b` hash-sampled TSVs to `data/sample/`.
- `hdfs.sh`: Creates HDFS directories, uploads `data/full/` with a 32 MB custom block size (`dfs.blocksize=33554432`), tests replication factor changes, and runs `hdfs fsck`.
- `mapreduce.sh`: Runs Python Hadoop Streaming (`mr/map.py`, `mr/reduce.py`) for Job 1 (`station`) and Job 2 (`duration`) on both `sample` and `full` datasets.
- `pig.sh` / `routes.pig`: Filters trips to 1–1440 minutes and computes top 20 start–end station pairs.
- `hive.sh` / `hive_tables.sql` / `hive_queries.sql`: Creates `raw_trips` (`EXTERNAL_TABLE`), `trips` (partitioned Parquet), and `stations` (transactional ORC `MANAGED_TABLE` for Hive 4.2.1+), then runs analytical queries.
- `charts.py`: Generates 5 Matplotlib PNG charts in `charts/`.
- `validate.py`: Runs 14 automated numerical, station-normalization, HDFS, MapReduce, Pig, Hive, and chart consistency checks.
- `SCREENSHOT_GUIDE.md`: Exact commands for capturing academic examination screenshots.

## Execution Notes

1. **December 2023 Partition:** The `202401-citibike-tripdata.zip` archive contains 410 trips (374 valid after 1–1440 min filtering) that started in late December 2023 and ended in January 2024, producing 4 `month` partitions (`2023-12`, `2024-01`, `2024-02`, `2024-03`).
2. **Hive 4.2.1 Managed Table:** Hive 4.x translates non-transactional `CREATE TABLE` statements to `EXTERNAL_TABLE`. `hive_tables.sql` enables `DbTxnManager` and defines `stations` with `STORED AS ORC TBLPROPERTIES ('transactional'='true')` so it is a genuine `MANAGED_TABLE`.
3. **Execution Mode:** Existing logs reflect single-node HDFS and `LocalJobRunner` execution.

## How to Run

```bash
python3 preprocess.py | tee logs/preprocess.txt
bash hdfs.sh
bash mapreduce.sh
bash pig.sh
bash hive.sh
python3 charts.py
python3 validate.py
```
