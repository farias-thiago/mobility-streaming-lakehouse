-- Iceberg tables, created through Trino because Flink DDL cannot declare hidden partition transforms.
CREATE SCHEMA IF NOT EXISTS iceberg.bronze;
CREATE SCHEMA IF NOT EXISTS iceberg.silver;
CREATE SCHEMA IF NOT EXISTS iceberg.gold;

-- Every valid event exactly once (deduplicated on event_id), with where it came from in the topic.
CREATE TABLE IF NOT EXISTS iceberg.bronze.trip_events (
  event_id VARCHAR, trip_id VARCHAR, event_type VARCHAR, event_time TIMESTAMP(6), zone_id INTEGER,
  vendor_id INTEGER, passenger_count INTEGER, trip_distance_miles DOUBLE, fare_amount DOUBLE,
  total_amount DOUBLE, payment_type INTEGER,
  kafka_partition INTEGER, kafka_offset BIGINT, kafka_timestamp TIMESTAMP(6), processed_at TIMESTAMP(6)
) WITH (partitioning = ARRAY['day(event_time)'], format = 'PARQUET');

-- Events that broke a contract rule: the same rows also go to the dead-letter topic.
CREATE TABLE IF NOT EXISTS iceberg.bronze.trip_events_rejected (
  event_id VARCHAR, event_type VARCHAR, event_time TIMESTAMP(6), zone_id INTEGER, fare_amount DOUBLE,
  trip_distance_miles DOUBLE, rule VARCHAR, kafka_partition INTEGER, kafka_offset BIGINT, processed_at TIMESTAMP(6)
) WITH (format = 'PARQUET');
