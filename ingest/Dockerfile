FROM apache/airflow:2.10.5-python3.12

# State dir for the named volume: must exist and be owned by `airflow` in the
# image, otherwise Docker creates the volume root-owned and Airflow can't write.
USER root
RUN mkdir -p /airflow_state && chown airflow:root /airflow_state \
 && apt-get update && apt-get install -y --no-install-recommends default-jre-headless \
 && rm -rf /var/lib/apt/lists/*
USER airflow
ENV JAVA_HOME=/usr/lib/jvm/default-java

# pyhive+thrift: talk to HiveServer2 (NOSASL needs no libsasl).
# pyspark (+ Java above) and pymongo: run the Hive -> MongoDB Spark job from Airflow in local mode.
# pytest: tests/ (docker compose exec ingest python -m pytest /opt/airflow/tests)
RUN pip install --no-cache-dir pyhive thrift pyspark==3.5.3 pymongo pytest

COPY --chown=airflow:root download_opencellid.py apply_ddl.py run_sql.py /opt/airflow/ingest/
COPY --chown=airflow:root dags/ /opt/airflow/dags/

# Dev-grade: `standalone` runs scheduler + webserver + SQLite in one container.
# For production switch to a Postgres-backed multi-container Airflow.
# Remove PID files left behind by an unclean stop (Docker restart/crash); otherwise the webserver
# refuses to start and Airflow silently runs without a UI.
CMD ["bash", "-c", "rm -f \"${AIRFLOW_HOME}\"/*.pid; exec /entrypoint standalone"]
