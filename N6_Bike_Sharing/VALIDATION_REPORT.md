# Validation Report — N6 Bike Sharing Demand

**Group:** 9 | **Category:** NON-CE | **Environment:** Windows (Python 3.12; Hadoop/Pig/Hive not installed)

## Automated 14-Point Validation (`python validate.py`)

| # | Check | Status | Notes |
|---|---|---|---|
| 1 | Result File Availability | PASS | All 13 required TSVs present |
| 2 | MR vs Hive Top-20 Station Counts | PASS | `matched=20/20, max_diff=0` |
| 3 | Weekly vs Overall Station Demand | PASS | `weekly_sum=6664953, flows_starts=6664953` |
| 4 | Hourly vs Rider Summary Totals | PASS | `hourly=(5787109, 883650)` |
| 5 | Weighted MR vs Hive Duration Averages | PASS | `max_diff=0.000000 min` |
| 6 | Duration Buckets vs Total Valid Trips | PASS | `buckets=6670759, valid_trips=6670759` |
| 7 | Station Imbalance Identity | PASS | `mismatches=0` |
| 8 | Aggregate Station Imbalance Reconciliation | FAIL | `quality.tsv` has 5 columns; expected 7 (requires rerunning `hive_queries.sql`) |
| 9 | Confirmed Station ID Normalization | FAIL | `unresolved_pairs=93` in stale `results/flows.tsv` (requires rerunning `run_all.sh`) |
| 10 | Pig Top-20 Route Verification | PASS | `rows=20, unnormalized_ids=0` |
| 11 | Hive Managed Table Metadata | FAIL | `MANAGED_TABLE` not in stale `logs/hive_tables.log` (requires rerunning `hive_tables.sql`) |
| 12 | HDFS Mandatory Requirements | PASS | All 4 HDFS logs present & `HEALTHY` |
| 13 | Sample vs Full Execution Evidence | PASS | All 4 MapReduce logs present |
| 14 | Chart Source Consistency | PASS | All 5 charts up-to-date |

## Blocked Requirements on Windows

- **HDFS, MapReduce, Pig, and Hive Execution:** `hadoop`, `pig`, `hive`, and `wsl` are not installed on this Windows machine.
- **Resolution:** Run `bash run_all.sh` on the Linux Hadoop/Pig/Hive environment to regenerate all normalized outputs, verify `Table Type: MANAGED_TABLE`, pass all 14 checks in `validate.py` (exit code 0), and regenerate `charts/*.png` and `N6_Bike_Sharing_Report.pdf`.
