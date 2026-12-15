CREATE DATABASE IF NOT EXISTS n6_bike;
USE n6_bike;

SET hive.support.concurrency=true;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

DROP TABLE IF EXISTS raw_trips;
CREATE EXTERNAL TABLE raw_trips (
    ride_id STRING,
    started_at STRING,
    ended_at STRING,
    start_id STRING,
    start_name STRING,
    end_id STRING,
    end_name STRING,
    rider STRING,
    start_ms BIGINT,
    end_ms BIGINT,
    source_month STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '${hivevar:BASE}/raw';

DROP TABLE IF EXISTS trips;
CREATE TABLE trips (
    ride_id STRING,
    started_at STRING,
    ended_at STRING,
    start_id STRING,
    start_name STRING,
    end_id STRING,
    end_name STRING,
    rider STRING,
    duration DOUBLE
)
PARTITIONED BY (month STRING)
STORED AS PARQUET;

INSERT OVERWRITE TABLE trips PARTITION(month)
SELECT
    ride_id,
    started_at,
    ended_at,
    start_id,
    start_name,
    end_id,
    end_name,
    rider,
    (end_ms - start_ms) / 60000.0,
    source_month
FROM raw_trips
WHERE end_ms - start_ms BETWEEN 60000 AND 86400000;

-- Genuine ACID transactional managed ORC dimension table (prevents Hive 4.x TRANSLATED_TO_EXTERNAL)
DROP TABLE IF EXISTS stations;
CREATE TABLE stations (
    station_id STRING,
    station_name STRING
)
STORED AS ORC
TBLPROPERTIES ('transactional'='true');

INSERT OVERWRITE TABLE stations
SELECT station_id, MAX(station_name)
FROM (
    SELECT start_id AS station_id, start_name AS station_name FROM trips
    UNION ALL
    SELECT end_id AS station_id, end_name AS station_name FROM trips
) s
WHERE station_id IS NOT NULL AND station_id != ''
GROUP BY station_id;

SHOW TABLES;
SHOW PARTITIONS trips;
DESCRIBE FORMATTED raw_trips;
DESCRIBE FORMATTED trips;
DESCRIBE FORMATTED stations;
