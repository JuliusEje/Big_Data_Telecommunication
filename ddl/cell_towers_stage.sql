-- STAGE: landing table for ONE OpenCellID CSV (header line skipped). `LOAD DATA LOCAL INPATH` in
-- sql/raw_ingest.sql copies the file into /user/hadoop/opencellid/stage; it is emptied again afterwards
-- (external.table.purge makes TRUNCATE work on this external table).
CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cell_towers_stage (
  radio         STRING,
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
COMMENT 'Temporary landing zone for the CSV that is being ingested'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/user/hadoop/opencellid/stage'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='true');
