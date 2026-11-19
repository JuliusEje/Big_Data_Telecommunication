"""Airflow DAG (daily): OpenCellID -> RAW (HDFS) -> FINAL (HDFS) -> Hive -> MongoDB.

One DAG for initial load and daily delta load:
  hive_ddl          create Hive tables from ddl/*.sql, MSCK REPAIR
  check_baseline    branch: is there a full dump in RAW (or was full_reload requested)?
  download_full     only without baseline / on full_reload: download + unpack cell_towers.csv.gz
  raw_ingest_full   HiveQL: full dump -> raw/radio=*/batch=full-<download date>/
  download_diff     download + unpack the diff for {{ ds }}
  raw_ingest_diff   HiveQL: diff -> raw/radio=*/batch=diff-<ds>/
  raw_to_final      Spark: merge full dump(s) + all diffs, clean, de-duplicate -> final/ (Parquet)
  hive_final_partitions  MSCK REPAIR on FINAL, sanity counts
  final_to_mongo    Spark: enhance + collection swap into MongoDB

Param full_reload (default false): download a fresh full dump even if a baseline exists
("Trigger DAG w/ config" -> {"full_reload": true}).
See README.md for the business rules of each step.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

INGEST = "/opt/airflow/ingest"
JOBS = "/opt/airflow/spark_jobs"
OUT_DIR = "/data"
SQL = "/opt/airflow/sql"
FULL_GZ = f"{OUT_DIR}/cell_towers.csv.gz"
DIFF_CSV = f"{OUT_DIR}/diff/OCID-diff-cell-export-{{{{ ds }}}}-T000000.csv"
API_KEY_ENV = {"OPENCELLID_API_KEY": "{{ var.value.OPENCELLID_API_KEY }}"}


def spark(job, cores=2):
    return (f"spark-submit --master 'local[{cores}]' --driver-memory 1g --conf spark.hadoop.dfs.replication=2 "
            f"{JOBS}/{job}.py")


def raw_ingest(input_path, batch):
    return f"python3 {INGEST}/run_sql.py {SQL}/raw_ingest.sql --var input={input_path} --var batch={batch}"


def has_full_baseline(partitions):
    """True if any RAW partition (e.g. 'radio=GSM/batch=full-2026-11-09') comes from a full dump."""
    return any("/batch=full-" in p for p in partitions)


def raw_partitions():
    from pyhive import hive

    cur = hive.Connection(host=os.environ.get("HIVE_HOST", "hive"), port=10000,
                          username="hive", auth="NOSASL").cursor()
    cur.execute("SHOW PARTITIONS telecom.cell_towers_raw")
    return [row[0] for row in cur.fetchall()]


with DAG(
    dag_id="opencellid",
    schedule="0 6 * * *",  # 06:00 UTC daily
    start_date=datetime(2026, 11, 18),
    catchup=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10), "execution_timeout": timedelta(hours=2)},
    params={"full_reload": Param(False, type="boolean",
                                 description="Download a fresh full dump even if RAW already has one")},
    tags=["opencellid", "telecom"],
) as dag:
    ddl = BashOperator(task_id="hive_ddl", bash_command=f"python3 {INGEST}/apply_ddl.py")

    @task.branch(task_id="check_baseline")
    def check_baseline(params=None):
        if params["full_reload"]:
            print("full_reload requested -> loading a fresh full dump")
            return "download_full"
        if has_full_baseline(raw_partitions()):
            print("baseline found in RAW -> delta load only")
            return "download_diff"
        print("no full dump in RAW -> initial load first")
        return "download_full"

    branch = check_baseline()

    download_full = BashOperator(
        task_id="download_full",
        bash_command=(f"python3 {INGEST}/download_opencellid.py --mode full --out {OUT_DIR}"
                      "{{ ' --force' if params.full_reload else '' }}"),
        env=API_KEY_ENV,
        append_env=True,
        retries=0,  # the full dump counts against the daily API quota
    )
    raw_full = BashOperator(
        task_id="raw_ingest_full",
        # batch = date the dump was downloaded (file mtime), not the run date
        bash_command=raw_ingest(f"{OUT_DIR}/cell_towers.csv", f"full-$(date -u -r {FULL_GZ} +%F)"),
    )
    download_diff = BashOperator(
        task_id="download_diff",
        bash_command=f'python3 {INGEST}/download_opencellid.py --mode diff --date "{{{{ ds }}}}" --out {OUT_DIR}',
        env=API_KEY_ENV,
        append_env=True,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,  # runs after the full load or without it
    )
    raw_diff = BashOperator(task_id="raw_ingest_diff", bash_command=raw_ingest(DIFF_CSV, "diff-{{ ds }}"))
    final = BashOperator(task_id="raw_to_final", bash_command=spark("raw_to_final"))
    tables = BashOperator(task_id="hive_final_partitions", bash_command=f"python3 {INGEST}/apply_ddl.py")
    mongo = BashOperator(task_id="final_to_mongo", bash_command=spark("final_to_mongo", cores=4))

    ddl >> branch >> [download_full, download_diff]
    download_full >> raw_full >> download_diff
    download_diff >> raw_diff >> final >> tables >> mongo
