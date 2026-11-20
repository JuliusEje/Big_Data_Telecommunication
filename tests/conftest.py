"""Make the pipeline modules importable, both from the repo (host) and inside the airflow container
(tests mounted at /opt/airflow/tests, jobs at /opt/airflow/spark_jobs, scripts at /opt/airflow/scripts, DAGs at /opt/airflow/dags)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for d in ("spark/jobs", "airflow", "airflow/dags", "spark_jobs", "scripts", "dags"):
    if (ROOT / d).is_dir():
        sys.path.insert(0, str(ROOT / d))
