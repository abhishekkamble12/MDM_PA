USE n6_bike;
SET hive.support.concurrency=true;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;
-- Q1 top stations, explicit JOIN, GROUP BY and aggregation.
INSERT OVERWRITE DIRECTORY '${hivevar:BASE}/output/top_stations' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT t.start_id,s.station_name,COUNT(*) AS trips FROM trips t JOIN stations s ON t.start_id=s.station_id GROUP BY t.start_id,s.station_name ORDER BY trips DESC,t.start_id LIMIT 20;
-- Q2 hourly counts, CASE and rider type; Q3 separate weekday/weekend.
INSERT OVERWRITE DIRECTORY '${hivevar:BASE}/output/hourly' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT CASE WHEN dayofweek(TO_DATE(started_at)) IN (1,7) THEN 'weekend' ELSE 'weekday' END AS day_type, HOUR(CAST(started_at AS TIMESTAMP)) AS hr, SUM(CASE WHEN rider='member' THEN 1 ELSE 0 END) AS members, SUM(CASE WHEN rider='casual' THEN 1 ELSE 0 END) AS casual FROM trips GROUP BY CASE WHEN dayofweek(TO_DATE(started_at)) IN (1,7) THEN 'weekend' ELSE 'weekday' END,HOUR(CAST(started_at AS TIMESTAMP)) ORDER BY day_type,hr;
INSERT OVERWRITE DIRECTORY '${hivevar:BASE}/output/rider_summary' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT rider,COUNT(*) AS trips,AVG(duration) AS avg_minutes FROM trips GROUP BY rider;
-- Q4 mutually exclusive duration buckets.
INSERT OVERWRITE DIRECTORY '${hivevar:BASE}/output/durations' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT bucket,COUNT(*) FROM (SELECT CASE WHEN duration<5 THEN '01-05' WHEN duration<10 THEN '05-10' WHEN duration<20 THEN '10-20' WHEN duration<30 THEN '20-30' WHEN duration<60 THEN '30-60' ELSE '60-1440' END AS bucket FROM trips) d GROUP BY bucket ORDER BY bucket;
-- Q5 positive net_loss = departures exceed arrivals; negative = gains.
INSERT OVERWRITE DIRECTORY '${hivevar:BASE}/output/flows' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT f.station_id,s.station_name,SUM(f.starts) AS starts,SUM(f.ends) AS ends,SUM(f.starts)-SUM(f.ends) AS net_loss FROM (SELECT start_id AS station_id,1 AS starts,0 AS ends FROM trips WHERE start_id IS NOT NULL AND start_id!='' UNION ALL SELECT end_id,0,1 FROM trips WHERE end_id IS NOT NULL AND end_id!='') f JOIN stations s ON f.station_id=s.station_id GROUP BY f.station_id,s.station_name ORDER BY net_loss DESC,f.station_id;
-- Weekly demand by Monday-start week, including partial boundary weeks.
INSERT OVERWRITE DIRECTORY '${hivevar:BASE}/output/weekly' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT week_start,station_id,station_name,trips,RANK() OVER (PARTITION BY week_start ORDER BY trips DESC) AS station_rank FROM (SELECT DATE_SUB(NEXT_DAY(TO_DATE(t.started_at),'MON'),7) AS week_start,t.start_id AS station_id,s.station_name,COUNT(*) AS trips FROM trips t JOIN stations s ON t.start_id=s.station_id GROUP BY DATE_SUB(NEXT_DAY(TO_DATE(t.started_at),'MON'),7),t.start_id,s.station_name) w;
INSERT OVERWRITE DIRECTORY '${hivevar:BASE}/output/quality' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT source_month,COUNT(*) AS raw_rows,SUM(CASE WHEN end_ms-start_ms BETWEEN 60000 AND 86400000 THEN 1 ELSE 0 END) AS valid_rows,SUM(CASE WHEN start_id IS NULL OR start_id='' THEN 1 ELSE 0 END) AS missing_start,SUM(CASE WHEN end_id IS NULL OR end_id='' THEN 1 ELSE 0 END) AS missing_end,SUM(CASE WHEN (end_ms-start_ms BETWEEN 60000 AND 86400000) AND (start_id IS NULL OR start_id='') THEN 1 ELSE 0 END) AS valid_missing_start,SUM(CASE WHEN (end_ms-start_ms BETWEEN 60000 AND 86400000) AND (end_id IS NULL OR end_id='') THEN 1 ELSE 0 END) AS valid_missing_end FROM raw_trips GROUP BY source_month;
-- Independent Top-20 start-end station pairs for cross-validation against Pig
INSERT OVERWRITE DIRECTORY '${hivevar:BASE}/output/hive_top20' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT start_id,end_id,MAX(start_name) AS start_name,MAX(end_name) AS end_name,COUNT(*) AS trips FROM trips WHERE start_id IS NOT NULL AND end_id IS NOT NULL AND start_id!='' AND end_id!='' GROUP BY start_id,end_id ORDER BY trips DESC,start_id ASC,end_id ASC LIMIT 20;
