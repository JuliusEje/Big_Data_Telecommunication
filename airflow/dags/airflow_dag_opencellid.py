"""Airflow DAG (daily): OpenCellID -> RAW (HDFS) -> FINAL (HDFS) -> Hive -> MongoDB, Spark steps in PySpark.

Initial load runs automatically when RAW has no full dump; afterwards only the daily diff is loaded.
Param full_reload: download a fresh full dump ("Trigger DAG w/ config" -> {"full_reload": true}).
Task chain: airflow/dags/opencellid_pipeline.py.
"""
from datetime import datetime

from opencellid_pipeline import build_dag, pyspark

dag = build_dag(
    "opencellid",
    raw_to_final_cmd=pyspark("raw_to_final"),
    # 4 cores = 4 parallel MongoDB writers (6 brought MongoDB close to its 2.5 GB memory limit)
    final_to_mongo_cmd=pyspark("final_to_mongo", cores=4),
    schedule="0 6 * * *",  # 06:00 UTC daily
    start_date=datetime(2026, 11, 18),
    catchup=True,
    tags=["opencellid", "telecom"],
    doc_md=__doc__,
)
