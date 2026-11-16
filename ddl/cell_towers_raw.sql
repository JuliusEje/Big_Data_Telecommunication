-- RAW layer: OpenCellID CSV exactly as delivered (all STRING), one folder per radio and per load batch.
--   /user/hadoop/opencellid/raw/radio=GSM/batch=full-2026-11-09/part-*.csv
--   /user/hadoop/opencellid/raw/radio=GSM/batch=diff-2026-11-10/part-*.csv
-- Written by spark/jobs/raw_ingest.py; partitions are registered with MSCK REPAIR TABLE.
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cell_towers_raw (
  mcc           STRING,
  net           STRING,
  area          STRING,
  cell          STRING,
  unit          STRING,
  lon           STRING,
  lat           STRING,
  `range`       STRING,
  samples       STRING,
  changeable    STRING,
  created       STRING,
  updated       STRING,
  averagesignal STRING
)
COMMENT 'OpenCellID raw CSV (full dumps + daily diffs)'
PARTITIONED BY (radio STRING, batch STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/user/hadoop/opencellid/raw';
