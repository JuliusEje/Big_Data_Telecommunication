FROM apache/hive:4.0.0

USER root
# Pre-create the metastore dir owned by `hive` so the named volume inherits it.
RUN mkdir -p /opt/hive/metastore && chown hive:hive /opt/hive/metastore
COPY hive-site.xml core-site.xml /opt/hive/conf/
USER hive
