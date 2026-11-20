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
