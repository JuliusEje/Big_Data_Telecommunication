"""Shared task chain of both DAGs; they differ only in the commands of the two Spark steps."""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

SCRIPTS = "/opt/airflow/scripts"
JOBS = "/opt/airflow/spark_jobs"
JAR = "/opt/airflow/spark_jars/opencellid-spark.jar"
OUT_DIR = "/data"
SQL = "/opt/airflow/sql"
FULL_GZ = f"{OUT_DIR}/cell_towers.csv.gz"
DIFF_CSV = f"{OUT_DIR}/diff/OCID-diff-cell-export-{{{{ ds }}}}-T000000.csv"
API_KEY_ENV = {"OPENCELLID_API_KEY": "{{ var.value.OPENCELLID_API_KEY }}"}
SPARK_SUBMIT = "spark-submit --master 'local[{cores}]' --driver-memory 1g --conf spark.hadoop.dfs.replication=2"


def pyspark(job, cores=2):
    return f"{SPARK_SUBMIT.format(cores=cores)} {JOBS}/{job}.py"


def spark_java(main_class, cores=2):
    return f"{SPARK_SUBMIT.format(cores=cores)} --class de.dhbw.opencellid.{main_class} {JAR}"


def raw_ingest(input_path, batch):
    return f"python3 {SCRIPTS}/run_sql.py {SQL}/raw_ingest.sql --var input={input_path} --var batch={batch}"


def has_full_baseline(partitions):
    return any("/batch=full-" in p for p in partitions)


def raw_partitions():
    from pyhive import hive

    cur = hive.Connection(host=os.environ.get("HIVE_HOST", "hive"), port=10000,
                          username="hive", auth="NOSASL").cursor()
    cur.execute("SHOW PARTITIONS telecom.cell_towers_raw")
    return [row[0] for row in cur.fetchall()]


def build_dag(dag_id, raw_to_final_cmd, final_to_mongo_cmd, schedule, start_date, catchup, tags, doc_md=None):
    with DAG(
        dag_id=dag_id,
        schedule=schedule,
        start_date=start_date,
        catchup=catchup,
        max_active_runs=1,
        dagrun_timeout=timedelta(hours=4),
        default_args={"retries": 2, "retry_delay": timedelta(minutes=10), "execution_timeout": timedelta(hours=2)},
        params={"full_reload": Param(False, type="boolean",
                                     description="Download a fresh full dump even if RAW already has one")},
        tags=tags,
        doc_md=doc_md,
    ) as dag:
        ddl = BashOperator(task_id="hive_ddl", bash_command=f"python3 {SCRIPTS}/apply_ddl.py")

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
            bash_command=(f"python3 {SCRIPTS}/download_opencellid.py --mode full --out {OUT_DIR}"
                          "{{ ' --force' if params.full_reload else '' }}"),
            env=API_KEY_ENV,
            append_env=True,
            retries=0,  # every attempt counts against the daily API quota
        )
        raw_full = BashOperator(
            task_id="raw_ingest_full",
            # batch = download date (file mtime), not the run date: a reused older dump must not look newer
            bash_command=raw_ingest(f"{OUT_DIR}/cell_towers.csv", f"full-$(date -u -r {FULL_GZ} +%F)"),
        )
        download_diff = BashOperator(
            task_id="download_diff",
            bash_command=f'python3 {SCRIPTS}/download_opencellid.py --mode diff --date "{{{{ ds }}}}" --out {OUT_DIR}',
            env=API_KEY_ENV,
            append_env=True,
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,  # also runs when the full branch was skipped
        )
        raw_diff = BashOperator(task_id="raw_ingest_diff", bash_command=raw_ingest(DIFF_CSV, "diff-{{ ds }}"))
        final = BashOperator(task_id="raw_to_final", bash_command=raw_to_final_cmd)
        tables = BashOperator(task_id="hive_final_partitions", bash_command=f"python3 {SCRIPTS}/apply_ddl.py")
        mongo = BashOperator(task_id="final_to_mongo", bash_command=final_to_mongo_cmd)

        ddl >> branch >> [download_full, download_diff]
        download_full >> raw_full >> download_diff
        download_diff >> raw_diff >> final >> tables >> mongo
    return dag
