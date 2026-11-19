"""Airflow DAG (daily): OpenCellID daily diff -> RAW (HDFS) -> FINAL (HDFS) -> Hive -> MongoDB.

Tasks
  download_diff        download + unpack the diff for {{ ds }} (OCID-diff-cell-export-<ds>-T000000.csv.gz)
  raw_ingest           Spark: diff CSV -> /user/hadoop/opencellid/raw/radio=*/batch=diff-<ds>/
  raw_to_final         Spark: merge full dump + all diffs, clean, de-duplicate -> .../final/ (Parquet)
  hive_tables          create/refresh Hive tables from ddl/*.sql, MSCK REPAIR, sanity counts
  final_to_mongo       Spark: enhance + upsert final layer into MongoDB (end-user database)
See README.md for the business rules of each step.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

INGEST = "/opt/airflow/ingest"
JOBS = "/opt/airflow/spark_jobs"
OUT_DIR = "/data"
SQL = "/opt/airflow/sql"


def spark(job, cores=2):
    # dfs.replication: HDFS replication is chosen by the writing client (Spark writes FINAL)
    return (f"spark-submit --master 'local[{cores}]' --driver-memory 1g --conf spark.hadoop.dfs.replication=2 "
            f"{JOBS}/{job}.py")


with DAG(
    dag_id="opencellid_daily_diff",
    schedule="0 6 * * *",  # 06:00 UTC daily
    start_date=datetime(2026, 11, 1),
    # Missed days (stack was down) are re-run on restart, one after another: every run shares the
    # stage table and rewrites the whole FINAL layer, so runs must never overlap.
    catchup=True,
    max_active_runs=1,
    # Diff may be published late -> a few retries, but fail visibly instead of looping for hours.
    dagrun_timeout=timedelta(hours=3),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10), "execution_timeout": timedelta(hours=1)},
    tags=["opencellid", "telecom"],
) as dag:
    download = BashOperator(
        task_id="download_diff",
        bash_command=f'python3 {INGEST}/download_opencellid.py --mode diff --date "{{{{ ds }}}}" --out {OUT_DIR}',
        env={"OPENCELLID_API_KEY": "{{ var.value.OPENCELLID_API_KEY }}"},
        append_env=True,
    )
    ddl = BashOperator(task_id="hive_ddl", bash_command=f"python3 {INGEST}/apply_ddl.py")
    raw = BashOperator(
        task_id="raw_ingest",
        # plain HiveQL (sql/raw_ingest.sql) executed through PyHive; HiveServer2 reads the CSV from /data
        bash_command=(
            f"python3 {INGEST}/run_sql.py {SQL}/raw_ingest.sql "
            f"--var input={OUT_DIR}/diff/OCID-diff-cell-export-{{{{ ds }}}}-T000000.csv --var batch=diff-{{{{ ds }}}}"
        ),
    )
    final = BashOperator(task_id="raw_to_final", bash_command=spark("raw_to_final"))
    tables = BashOperator(task_id="hive_final_partitions", bash_command=f"python3 {INGEST}/apply_ddl.py")
    # 4 cores = 4 parallel MongoDB writers (6 brought MongoDB close to its 2.5 GB memory limit)
    mongo = BashOperator(task_id="final_to_mongo", bash_command=spark("final_to_mongo", cores=4))

    download >> ddl >> raw >> final >> tables >> mongo
