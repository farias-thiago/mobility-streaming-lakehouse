# Mobility Streaming Lakehouse

A streaming lakehouse on public NYC taxi trips: Redpanda, Apache Flink, Apache Iceberg, Trino, Airflow and
Terraform on AWS. Work in progress.

```bash
make up      # start the local stack
make smoke   # Flink writes to Iceberg, Trino reads it back
```
