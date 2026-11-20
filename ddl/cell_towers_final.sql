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
