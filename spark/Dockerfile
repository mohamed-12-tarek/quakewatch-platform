FROM apache/spark:4.3.0-scala2.13-java17-python3-ubuntu

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# Bake the exact Spark/Scala-compatible Kafka connector and its runtime deps.
# The job must never download dependencies at container startup.
ARG MAVEN_BASE=https://repo1.maven.org/maven2
RUN set -eux; \
    curl -fsSL -o /opt/spark/jars/spark-sql-kafka-0-10_2.13-4.3.0.jar \
      "${MAVEN_BASE}/org/apache/spark/spark-sql-kafka-0-10_2.13/4.3.0/spark-sql-kafka-0-10_2.13-4.3.0.jar"; \
    curl -fsSL -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.13-4.3.0.jar \
      "${MAVEN_BASE}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.3.0/spark-token-provider-kafka-0-10_2.13-4.3.0.jar"; \
    curl -fsSL -o /opt/spark/jars/kafka-clients-3.9.2.jar \
      "${MAVEN_BASE}/org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar"; \
    curl -fsSL -o /opt/spark/jars/commons-pool2-2.13.1.jar \
      "${MAVEN_BASE}/org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar"; \
    curl -fsSL -o /opt/spark/jars/jsr305-3.0.0.jar \
      "${MAVEN_BASE}/com/google/code/findbugs/jsr305/3.0.0/jsr305-3.0.0.jar"; \
    curl -fsSL -o /opt/spark/jars/scala-parallel-collections_2.13-1.2.0.jar \
      "${MAVEN_BASE}/org/scala-lang/modules/scala-parallel-collections_2.13/1.2.0/scala-parallel-collections_2.13-1.2.0.jar"; \
    curl -fsSL -o /opt/spark/jars/postgresql-42.7.15.jar \
      "${MAVEN_BASE}/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar"

COPY spark/requirements.txt /tmp/spark-requirements.txt
RUN pip install --no-cache-dir -r /tmp/spark-requirements.txt

COPY config/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY spark/ /opt/quakewatch/spark/

# PySpark returns naive datetimes in the worker's local timezone and the sinks
# label them as UTC, so the container itself must run in UTC.
ENV PYTHONPATH=/opt/quakewatch \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=UTC

# Named volumes are initialised from the image directory on first use. Without
# these directories (owned by `spark`) the volumes are created root-owned and the
# non-root spark user cannot write checkpoints or Parquet.
RUN mkdir -p /checkpoints /data_lake \
    && chmod +x /opt/quakewatch/spark/entrypoint.sh \
    && chown -R spark:spark /opt/quakewatch /checkpoints /data_lake

USER spark

CMD ["/opt/quakewatch/spark/entrypoint.sh"]
