-- RAW ingest in plain HiveQL.  Run with ingest/run_sql.py (PyHive) or with beeline:
--   python3 run_sql.py sql/raw_ingest.sql --var input=/data/diff/OCID-diff-cell-export-2026-11-08-T000000.csv --var batch=diff-2026-11-08
--   beeline -u 'jdbc:hive2://hive:10000/;auth=noSasl' -f sql/raw_ingest.sql --hivevar input=... --hivevar batch=...
-- Parameters
--   input : CSV path as seen by the HiveServer2 container (./data is mounted at /data)
--   batch : load batch name, e.g. full-2026-11-09 or diff-2026-11-08 (becomes the `batch` partition)
-- Idempotent: re-running a batch overwrites only that batch's partitions.

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
-- the embedded metastore has no column-stats tables (see hive/hive-site.xml)
SET hive.stats.autogather=false;
SET hive.stats.column.autogather=false;

-- 1. land the file in HDFS (replaces whatever is in the stage table)
LOAD DATA LOCAL INPATH '${hivevar:input}' OVERWRITE INTO TABLE telecom.cell_towers_stage;

-- 2. write the RAW layer, partitioned by radio and batch; only rows with a usable radio are kept
INSERT OVERWRITE TABLE telecom.cell_towers_raw PARTITION (radio, batch)
SELECT mcc, net, area, cell, unit, lon, lat, `range`, samples, changeable, created, updated, averagesignal,
       UPPER(radio)           AS radio,
       '${hivevar:batch}'     AS batch
FROM telecom.cell_towers_stage
WHERE radio RLIKE '^[A-Za-z0-9_]{1,10}$';

-- 3. empty the landing zone again
TRUNCATE TABLE telecom.cell_towers_stage;
