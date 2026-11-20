"""Airflow DAG: daily OpenCellID pipeline (PySpark). Fresh full dump: Trigger DAG w/ config {"full_reload": true}."""
# Keep "Airflow DAG" in the docstring: Airflow's safe mode skips files without both words.
from datetime import datetime

from opencellid_pipeline import build_dag, pyspark

dag = build_dag(
    "opencellid",
    raw_to_final_cmd=pyspark("raw_to_final"),
    # 4 parallel MongoDB writers; 6 brought MongoDB close to its 2.5 GB memory limit
    final_to_mongo_cmd=pyspark("final_to_mongo", cores=4),
    schedule="0 6 * * *",
    start_date=datetime(2026, 11, 18),
    catchup=True,
    tags=["opencellid", "telecom"],
    doc_md=__doc__,
)
