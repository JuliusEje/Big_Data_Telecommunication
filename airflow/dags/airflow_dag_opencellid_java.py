"""Airflow DAG (manual): same pipeline as airflow_dag_opencellid.py, but the Spark steps are Java jobs
(spark/java, de.dhbw.opencellid.RawToFinal / FinalToMongo) instead of spark/jobs/*.py.

Manual only (schedule=None): both DAGs share the stage table, the FINAL layer and the MongoDB collection,
so they must never run at the same time. Trigger with a logical date whose diff is published, e.g.
    airflow dags trigger opencellid_java -e 2026-11-18T12:00:00
Task chain: airflow/dags/opencellid_pipeline.py.
"""
from datetime import datetime

from opencellid_pipeline import build_dag, spark_java

dag = build_dag(
    "opencellid_java",
    raw_to_final_cmd=spark_java("RawToFinal"),
    # 4 cores = 4 parallel MongoDB writers, as in the PySpark DAG
    final_to_mongo_cmd=spark_java("FinalToMongo", cores=4),
    schedule=None,
    start_date=datetime(2026, 11, 18),
    catchup=False,
    tags=["opencellid", "telecom", "java"],
    doc_md=__doc__,
)
