# Flink with the connectors the jobs need: Kafka (Redpanda), Avro with Schema Registry, Iceberg over a REST catalog
# with S3FileIO, and JDBC (Postgres) for the anomaly baseline lookup. All jobs are Flink SQL, so no Python runtime. Versions are pinned together: Iceberg's Flink runtime
# is built per Flink minor.
FROM flink:2.1.3-java17

ARG ICEBERG=1.12.0
ARG KAFKA_CONNECTOR=5.0.0-2.1
ARG FLINK=2.1.3
ARG HADOOP=3.4.3
ARG JDBC_CONNECTOR=4.1.0-2.1
ARG PGJDBC=42.7.15
ARG MAVEN=https://repo1.maven.org/maven2

RUN cd /opt/flink/lib \
    && curl -fsSLO ${MAVEN}/org/apache/iceberg/iceberg-flink-runtime-2.1/${ICEBERG}/iceberg-flink-runtime-2.1-${ICEBERG}.jar \
    && curl -fsSLO ${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG}/iceberg-aws-bundle-${ICEBERG}.jar \
    && curl -fsSLO ${MAVEN}/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR}/flink-sql-connector-kafka-${KAFKA_CONNECTOR}.jar \
    && curl -fsSLO ${MAVEN}/org/apache/flink/flink-sql-avro-confluent-registry/${FLINK}/flink-sql-avro-confluent-registry-${FLINK}.jar \
    && curl -fsSLO ${MAVEN}/org/apache/hadoop/hadoop-client-api/${HADOOP}/hadoop-client-api-${HADOOP}.jar \
    && curl -fsSLO ${MAVEN}/org/apache/hadoop/hadoop-client-runtime/${HADOOP}/hadoop-client-runtime-${HADOOP}.jar \
    && curl -fsSLO ${MAVEN}/org/apache/flink/flink-connector-jdbc-core/${JDBC_CONNECTOR}/flink-connector-jdbc-core-${JDBC_CONNECTOR}.jar \
    && curl -fsSLO ${MAVEN}/org/apache/flink/flink-connector-jdbc-postgres/${JDBC_CONNECTOR}/flink-connector-jdbc-postgres-${JDBC_CONNECTOR}.jar \
    && curl -fsSLO ${MAVEN}/org/postgresql/postgresql/${PGJDBC}/postgresql-${PGJDBC}.jar

# Checkpoints go to S3 (SeaweedFS locally, Amazon S3 on AWS): enable Flink's presto-based S3 filesystem plugin.
RUN mkdir -p /opt/flink/plugins/s3-fs-presto && cp /opt/flink/opt/flink-s3-fs-presto-${FLINK}.jar /opt/flink/plugins/s3-fs-presto/
