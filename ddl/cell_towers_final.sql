-- FINAL layer: full dump + all diffs merged, cleaned, de-duplicated (one row per cell), typed,
-- reduced to the columns needed for coverage queries, stored as Parquet partitioned by radio.
--   /user/hadoop/opencellid/final/radio=GSM/part-*.parquet
-- Written by spark/jobs/raw_to_final.py.
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cell_towers_final (
  mcc     INT,
  net     INT,
  area    INT,
  cell    BIGINT,
  unit    INT,
  lon     DOUBLE,
  lat     DOUBLE,
  `range` INT,
  samples INT,
  created BIGINT,
  updated BIGINT
)
COMMENT 'OpenCellID merged + cleaned cell towers (one row per radio/mcc/net/area/cell)'
PARTITIONED BY (radio STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/user/hadoop/opencellid/final';
