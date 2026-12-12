raw = LOAD '$BASE/raw' USING PigStorage('\t') AS (ride_id:chararray, started:chararray, ended:chararray, sid:chararray, sname:chararray, eid:chararray, ename:chararray, rider:chararray, start_ms:long, end_ms:long, month:chararray);
with_duration = FOREACH raw GENERATE sid, sname, eid, ename, LOWER(rider) AS rider, (end_ms-start_ms)/60000.0 AS duration;
valid = FILTER with_duration BY duration >= 1.0 AND duration <= 1440.0;
known = FILTER valid BY sid IS NOT NULL AND eid IS NOT NULL AND sid != '' AND eid != '';
pairs = GROUP known BY (sid,eid);
counts = FOREACH pairs GENERATE FLATTEN(group) AS (sid,eid), MAX(known.sname) AS start_name, MAX(known.ename) AS end_name, COUNT(known) AS trips;
ranked = ORDER counts BY trips DESC, sid ASC, eid ASC;
top20 = LIMIT ranked 20;
STORE top20 INTO '$BASE/output/pig_top20' USING PigStorage('\t');
