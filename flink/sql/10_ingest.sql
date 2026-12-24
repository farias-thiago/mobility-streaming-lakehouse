-- Job 1: trip events from Redpanda into Iceberg bronze, exactly once.
--   * contract rules (contracts/trip_event.contract.yaml): a breaking event goes to the dead-letter topic and to
--     bronze.trip_events_rejected, never to bronze.trip_events;
--   * duplicates: keep the first copy of each event_id (state kept 6 h, far longer than any replay delay);
--   * exactly once: Kafka offsets and Iceberg commits are both part of Flink's checkpoint.
-- {{TRIP_EVENT_AVSC}} is replaced by the contract's Avro schema when the job is submitted (mobility_lakehouse.flink).

SET 'pipeline.name' = 'ingest-trip-events';
SET 'table.exec.state.ttl' = '6 h';

CREATE TEMPORARY TABLE trip_events_src (
  -- must mirror the Avro contract exactly, including which fields are required (NOT NULL)
  event_id STRING NOT NULL,
  trip_id STRING NOT NULL,
  event_type STRING NOT NULL,
  event_time TIMESTAMP(3) NOT NULL,
  zone_id INT NOT NULL,
  vendor_id INT,
  passenger_count INT,
  trip_distance_miles DOUBLE,
  fare_amount DOUBLE,
  total_amount DOUBLE,
  payment_type INT,
  kafka_partition INT METADATA FROM 'partition' VIRTUAL,
  kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
  kafka_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
  proc_time AS PROCTIME(),
  WATERMARK FOR event_time AS event_time - INTERVAL '2' MINUTE
) WITH (
  'connector' = 'kafka',
  'topic' = 'mobility.trip-events.v1',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'properties.group.id' = 'flink-ingest',
  'properties.isolation.level' = 'read_committed',
  -- resume from the offsets Flink committed to Kafka on its last checkpoint; a brand-new group starts at the
  -- beginning of the topic
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = 'http://redpanda:8081',
  'avro-confluent.schema' = '{{TRIP_EVENT_AVSC}}'
);

CREATE TEMPORARY TABLE dead_letters (
  event_id STRING,
  event_type STRING,
  event_time TIMESTAMP(3),
  zone_id INT,
  fare_amount DOUBLE,
  trip_distance_miles DOUBLE,
  rule STRING,
  kafka_partition INT,
  kafka_offset BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'mobility.trip-events.dlq',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'format' = 'json',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = 'flink-ingest-dlq',
  -- Flink's default (1 h) is above Redpanda's transaction.max.timeout.ms (15 min); it must exceed the checkpoint
  -- interval (30 s) by a wide margin, so 10 min.
  'properties.transaction.timeout.ms' = '600000'
);

CREATE TEMPORARY VIEW checked AS
SELECT *,
  CASE
    WHEN zone_id NOT BETWEEN 1 AND 265 THEN 'zone_in_range'
    WHEN event_type = 'TRIP_ENDED' AND fare_amount < 0 THEN 'fare_not_negative'
    WHEN event_type = 'TRIP_ENDED' AND trip_distance_miles < 0 THEN 'distance_not_negative'
  END AS broken_rule
FROM trip_events_src;

CREATE TEMPORARY VIEW first_copies AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS copy_no
  FROM checked WHERE broken_rule IS NULL
) WHERE copy_no = 1;

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO lake.bronze.trip_events
  SELECT event_id, trip_id, event_type, event_time, zone_id, vendor_id, passenger_count, trip_distance_miles,
         fare_amount, total_amount, payment_type, kafka_partition, kafka_offset,
         CAST(kafka_timestamp AS TIMESTAMP(6)), CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6))
  FROM first_copies;

  INSERT INTO dead_letters
  SELECT event_id, event_type, event_time, zone_id, fare_amount, trip_distance_miles, broken_rule,
         kafka_partition, kafka_offset
  FROM checked WHERE broken_rule IS NOT NULL;

  INSERT INTO lake.bronze.trip_events_rejected
  SELECT event_id, event_type, event_time, zone_id, fare_amount, trip_distance_miles, broken_rule,
         kafka_partition, kafka_offset, CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6))
  FROM checked WHERE broken_rule IS NOT NULL;
END;
