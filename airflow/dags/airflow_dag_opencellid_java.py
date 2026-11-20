"""Airflow DAG: same pipeline with the Java Spark jobs. Manual only: both DAGs share stage table, FINAL and MongoDB,
so they must never run at the same time."""
# Keep "Airflow DAG" in the docstring: Airflow's safe mode skips files without both words.
from datetime import datetime

from opencellid_pipeline import build_dag, spark_java

dag = build_dag(
    "opencellid_java",
    raw_to_final_cmd=spark_java("RawToFinal"),
    final_to_mongo_cmd=spark_java("FinalToMongo", cores=4),
    schedule=None,
    start_date=datetime(2026, 11, 18),
    catchup=False,
    tags=["opencellid", "telecom", "java"],
    doc_md=__doc__,
)
