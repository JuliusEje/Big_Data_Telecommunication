"""Airflow DAG (manual): full OpenCellID database -> RAW -> FINAL -> Hive -> MongoDB.

Run once for the initial load (and for a fresh baseline). Same steps as the daily DAG,
but the input is cell_towers.csv.gz (batch name full-<ds>).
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
    dag_id="opencellid_full_load",
    schedule=None,  # manual
    start_date=datetime(2026, 11, 1),
    catchup=False,
    dagrun_timeout=timedelta(hours=4),
    default_args={"execution_timeout": timedelta(hours=2)},
    tags=["opencellid", "telecom"],
) as dag:
    download = BashOperator(
        task_id="download_full",
        # skips the download if /data/cell_towers.csv.gz already exists; unpacks to .csv
        bash_command=f"python3 {INGEST}/download_opencellid.py --mode full --out {OUT_DIR}",
        env={"OPENCELLID_API_KEY": "{{ var.value.OPENCELLID_API_KEY }}"},
        append_env=True,
    )
    ddl = BashOperator(task_id="hive_ddl", bash_command=f"python3 {INGEST}/apply_ddl.py")
    raw = BashOperator(
        task_id="raw_ingest",
        # plain HiveQL (sql/raw_ingest.sql) executed through PyHive; HiveServer2 reads the CSV from /data
        bash_command=(
            f"python3 {INGEST}/run_sql.py {SQL}/raw_ingest.sql "
            f"--var input={OUT_DIR}/cell_towers.csv --var batch=full-{{{{ ds }}}}"
        ),
    )
    final = BashOperator(task_id="raw_to_final", bash_command=spark("raw_to_final"))
    tables = BashOperator(task_id="hive_final_partitions", bash_command=f"python3 {INGEST}/apply_ddl.py")
    # 4 cores = 4 parallel MongoDB writers (6 brought MongoDB close to its 2.5 GB memory limit)
    mongo = BashOperator(task_id="final_to_mongo", bash_command=spark("final_to_mongo", cores=4))

    download >> ddl >> raw >> final >> tables >> mongo
