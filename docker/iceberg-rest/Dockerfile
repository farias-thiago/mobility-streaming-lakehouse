# Iceberg's REST catalog with a Postgres backend. The stock image keeps its state in SQLite, which takes one writer
# at a time: when the bronze and rejected sinks commit together on a checkpoint, the second commit got SQLITE_BUSY,
# a 500, and Flink a CommitStateUnknownException (found by the chaos test). Postgres handles concurrent commits.
FROM apache/iceberg-rest-fixture:1.10.1
ARG PGJDBC=42.7.15
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/${PGJDBC}/postgresql-${PGJDBC}.jar /usr/lib/iceberg-rest/postgresql.jar
CMD ["java", "-cp", "iceberg-rest-adapter.jar:postgresql.jar", "org.apache.iceberg.rest.RESTCatalogServer"]
