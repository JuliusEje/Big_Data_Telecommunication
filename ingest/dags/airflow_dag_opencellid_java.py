"""Airflow DAG (manual): same pipeline as opencellid_daily_diff, but the Spark steps are Java jobs.

Tasks are identical to airflow_dag_opencellid.py; only raw_to_final and final_to_mongo run the Java ports
(spark/java, de.dhbw.opencellid.RawToFinal / FinalToMongo) instead of spark/jobs/*.py.

Manual only (schedule=None): both DAGs share the stage table, the FINAL layer and the MongoDB collection,
so they must never run at the same time. Trigger with a logical date, e.g.
    airflow dags trigger opencellid_daily_diff_java -e 2026-11-18
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

INGEST = "/opt/airflow/ingest"
JAR = "/opt/airflow/spark_jars/opencellid-spark.jar"
OUT_DIR = "/data"
SQL = "/opt/airflow/sql"


def spark_java(main_class, cores=2):
    # same resources as the PySpark tasks, so runtimes are comparable
    return (f"spark-submit --master 'local[{cores}]' --driver-memory 1g --conf spark.hadoop.dfs.replication=2 "
            f"--class de.dhbw.opencellid.{main_class} {JAR}")


with DAG(
    dag_id="opencellid_daily_diff_java",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10), "execution_timeout": timedelta(hours=1)},
    tags=["opencellid", "telecom", "java"],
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
        bash_command=(
            f"python3 {INGEST}/run_sql.py {SQL}/raw_ingest.sql "
            f"--var input={OUT_DIR}/diff/OCID-diff-cell-export-{{{{ ds }}}}-T000000.csv --var batch=diff-{{{{ ds }}}}"
        ),
    )
    final = BashOperator(task_id="raw_to_final", bash_command=spark_java("RawToFinal"))
    tables = BashOperator(task_id="hive_final_partitions", bash_command=f"python3 {INGEST}/apply_ddl.py")
    # 4 cores = 4 parallel MongoDB writers, as in the Python DAG
    mongo = BashOperator(task_id="final_to_mongo", bash_command=spark_java("FinalToMongo", cores=4))

    download >> ddl >> raw >> final >> tables >> mongo
