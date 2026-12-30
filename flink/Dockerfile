# Apache Flink 1.20 image for the streaming platform's Flink services.
# Extends the official Flink image with Python + PyFlink + the connector
# jars the stream-processing job needs. The same image serves as
# jobmanager, taskmanager, and the job submitter (see docker-compose.yml).
#
# Versions must match: PyFlink 1.20.0 with Flink 1.20.6 (same minor),
# connector jars built for Flink 1.20. All three jar URLs were verified
# against repo1.maven.org (HTTP 200) when this milestone was built.
FROM flink:1.20.6-scala_2.12-java17

ARG KAFKA_CONNECTOR_VERSION=3.3.0-1.20
ARG JDBC_CONNECTOR_VERSION=3.3.0-1.20
ARG POSTGRES_JDBC_VERSION=42.7.4

# Python 3.10 (Ubuntu jammy) + pip, then a venv for the PyFlink client
# and the taskmanager Python workers. The official image ships no
# Python; the entrypoint drops to the `flink` user for every command, so
# the venv and the job code are chowned to flink below.
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        python3 python3-pip python3-venv curl && \
    rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/venv
COPY flink/requirements.txt /tmp/flink-requirements.txt
RUN /opt/venv/bin/pip install --no-cache-dir -r /tmp/flink-requirements.txt && \
    rm /tmp/flink-requirements.txt

ENV PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/opt/flink-job \
    FLINK_JOB_ROOT=/opt/flink-job

# Connector jars: Kafka source and JDBC sink for the job, plus the
# Postgres driver the JDBC sink needs. Jars in $FLINK_HOME/lib are on
# the classpath of the jobmanager, the taskmanagers, and the `flink run`
# client, so the job needs no add_jars call.
RUN curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar \
        https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar && \
    curl -fsSL -o /opt/flink/lib/flink-connector-jdbc-${JDBC_CONNECTOR_VERSION}.jar \
        https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/${JDBC_CONNECTOR_VERSION}/flink-connector-jdbc-${JDBC_CONNECTOR_VERSION}.jar && \
    curl -fsSL -o /opt/flink/lib/postgresql-${POSTGRES_JDBC_VERSION}.jar \
        https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar

# The job code: the backend's app package, so the job reads the same
# settings the backend uses (Kafka bootstrap servers, JDBC URL).
COPY backend/app /opt/flink-job/app

RUN chown -R flink:flink /opt/venv /opt/flink-job && \
    chown flink:flink /opt/flink/lib/flink-sql-connector-kafka-*.jar \
        /opt/flink/lib/flink-connector-jdbc-*.jar /opt/flink/lib/postgresql-*.jar
