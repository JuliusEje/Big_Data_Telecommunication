# Corporate root CAs from ./certs are trusted for the Maven download (Zscaler)
FROM maven:3.9-eclipse-temurin-17 AS jar
COPY --from=certs . /certs/
RUN for c in /certs/*.pem; do [ -f "$c" ] && keytool -importcert -noprompt -cacerts -storepass changeit \
      -alias "$(basename "$c")" -file "$c" || true; done
WORKDIR /build
COPY --from=sparkjava pom.xml .
COPY --from=sparkjava src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp package

FROM apache/airflow:2.10.5-python3.12

# Must exist and be owned by `airflow`, otherwise Docker creates the volume root-owned
USER root
RUN mkdir -p /airflow_state && chown airflow:root /airflow_state \
 && apt-get update && apt-get install -y --no-install-recommends default-jre-headless \
 && rm -rf /var/lib/apt/lists/*
USER airflow
ENV JAVA_HOME=/usr/lib/jvm/default-java

RUN pip install --no-cache-dir pyhive thrift pyspark==3.5.3 pymongo pytest

COPY --chown=airflow:root download_opencellid.py apply_ddl.py run_sql.py /opt/airflow/scripts/
COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --from=jar --chown=airflow:root /build/target/opencellid-spark.jar /opt/airflow/spark_jars/

# Stale PID files from an unclean stop would keep the webserver from starting
CMD ["bash", "-c", "rm -f \"${AIRFLOW_HOME}\"/*.pid; exec /entrypoint standalone"]
