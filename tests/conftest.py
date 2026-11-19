"""Make the pipeline modules importable, both from the repo (host) and inside the ingest container
(tests mounted at /opt/airflow/tests, jobs at /opt/airflow/spark_jobs, DAGs at /opt/airflow/dags)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for d in ("spark/jobs", "ingest", "ingest/dags", "spark_jobs", "dags"):
    if (ROOT / d).is_dir():
        sys.path.insert(0, str(ROOT / d))
