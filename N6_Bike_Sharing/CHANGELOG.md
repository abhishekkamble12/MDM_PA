# Changelog — N6 Bike Sharing Demand

## [2026-12-15] Final Debugging, Evidence-Based Normalization & Strict Validation

- **`N6_Bike_Sharing/preprocess.py`**: Replaced blind trailing-zero padding with two-pass evidence-based station ID normalization (`build_station_mapping()` + `haversine_m()` with 150m tolerance and exact station name match). Generates `results/station_normalization_audit.tsv` with `original_id`, `canonical_id`, `station_name`, `coordinate_evidence`, `distance`, `affected_records`, and `mapping_decision`.
- **`N6_Bike_Sharing/hive_tables.sql`**: Configured Hive 4.2.1 ACID properties (`hive.support.concurrency=true`, `DbTxnManager`), defined `stations` as `STORED AS ORC TBLPROPERTIES ('transactional'='true')` to prevent `TRANSLATED_TO_EXTERNAL`, and switched `stations` population to `INSERT INTO TABLE stations`.
- **`N6_Bike_Sharing/hive_queries.sql`**: Added ACID/concurrency session settings and extended the `quality` query to compute `valid_missing_start` and `valid_missing_end` among duration-valid trips.
- **`N6_Bike_Sharing/validate.py`**: Removed `abs(net_sum) >= 0`, implemented `expected_net_imbalance = valid_missing_end - valid_missing_start`, and extended to 14 strict checks returning exit code 0 only when all 14 checks pass.
- **`N6_Bike_Sharing/run_all.sh`**: Added reproducible end-to-end Linux execution script with automatic backup of `results/` and `logs/` and `set -euo pipefail`.
- **`N6_Bike_Sharing/SCREENSHOT_GUIDE.md`** & **`N6_Bike_Sharing/README.md`**: Added Group 9 metadata, Hive 4.2.1 managed table notes, December 2023 partition explanation, and exact screenshot commands.
