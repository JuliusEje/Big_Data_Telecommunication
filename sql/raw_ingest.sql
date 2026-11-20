-- Parameters: input = CSV path inside the Hive container (/data), batch = e.g. full-2026-11-09 / diff-2026-11-08

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
-- the embedded Derby metastore has no column-stats tables
SET hive.stats.autogather=false;
SET hive.stats.column.autogather=false;

LOAD DATA LOCAL INPATH '${hivevar:input}' OVERWRITE INTO TABLE telecom.cell_towers_stage;

INSERT OVERWRITE TABLE telecom.cell_towers_raw PARTITION (radio, batch)
SELECT mcc, net, area, cell, unit, lon, lat, `range`, samples, changeable, created, updated, averagesignal,
       UPPER(radio)           AS radio,
       '${hivevar:batch}'     AS batch
FROM telecom.cell_towers_stage
WHERE radio RLIKE '^[A-Za-z0-9_]{1,10}$';

TRUNCATE TABLE telecom.cell_towers_stage;
