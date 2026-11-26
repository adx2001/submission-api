# Flink image with the connectors needed by the streaming job:
#   - Kafka SQL connector (source)
#   - JDBC connector + PostgreSQL driver (upsert sink)
#
# Building this locally keeps the environment reproducible: `docker compose
# build` fetches the same pinned versions every time.

FROM flink:1.19.1-scala_2.12

ARG KAFKA_CONNECTOR_VERSION=3.2.0-1.19
ARG JDBC_CONNECTOR_VERSION=3.2.0-1.19
ARG POSTGRES_JDBC_VERSION=42.7.3

ADD https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/${JDBC_CONNECTOR_VERSION}/flink-connector-jdbc-${JDBC_CONNECTOR_VERSION}.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar /opt/flink/lib/

# ADD from a URL creates root-owned files; the flink process runs as the
# unprivileged flink user and must be able to read the jars.
# Checkpoints are written to a named volume, so its directory must be writable
# by the same user too.
USER root
RUN chmod 644 /opt/flink/lib/*.jar \
    && mkdir -p /opt/flink/checkpoints \
    && chown flink:flink /opt/flink/checkpoints
USER flink
