-- Job 1: trip events from Redpanda into Iceberg bronze (exactly once) and silver demand windows.
--   * contract rules (contracts/trip_event.contract.yaml): a breaking event goes to the dead-letter topic and to
--     bronze.trip_events_rejected, never to bronze.trip_events;
--   * duplicates: keep the first copy of each event_id (state kept 6 h, far longer than any replay delay);
--   * exactly once: Kafka offsets and Iceberg commits are both part of Flink's checkpoint.
--   * silver: pickups, dropoffs and revenue per zone and 5-minute window, written as upserts, so an event that
--     arrives late still corrects its window; an event more than an hour behind the latest event time already
--     seen in its partition is too late: it goes to silver.late_events and is counted, never silently dropped.
--     The reference is a running max kept in checkpointed state, not CURRENT_WATERMARK: Flink does not checkpoint
--     watermarks, so after a restore the replayed events met an empty watermark and too-late events slipped into
--     silver (the chaos test caught 3,853 of them). With checkpointed state the decision is the same with or
--     without crashes;
--   * zone windows for the scoring job (20_score.sql): pickups per zone in 1-hour windows sliding every 15 minutes,
--     with the zone's previous 24 hours, published to mobility.zone-windows.v1. Scoring runs as its own job: a model
--     change restarts it without touching ingestion, and Flink's planner handles two small jobs in seconds where
--     one job with every step took minutes, and sometimes never finished.
-- The contract's Avro schema (in double braces) is filled when the job is submitted (mobility_lakehouse.flink.render).
-- Comment lines are stripped before the script goes to the SQL client.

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

-- upsert target: the primary key becomes the Iceberg identifier fields (format v2, equality deletes)
CREATE TABLE IF NOT EXISTS lake.silver.zone_demand_5m (
  zone_id INT NOT NULL,
  window_start TIMESTAMP(6) NOT NULL,
  pickups BIGINT,
  dropoffs BIGINT,
  revenue DECIMAL(18, 2),
  last_arrival TIMESTAMP(6),
  PRIMARY KEY (zone_id, window_start) NOT ENFORCED
) WITH ('format-version' = '2', 'write.upsert.enabled' = 'true');

CREATE TEMPORARY TABLE zone_windows (
  zone_id INT,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  pickups BIGINT,
  pickups_prev_day BIGINT,
  first_in_day TIMESTAMP(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'mobility.zone-windows.v1',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'format' = 'json',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = 'flink-ingest-windows',
  'properties.transaction.timeout.ms' = '600000'
);

CREATE TEMPORARY VIEW checked AS
SELECT *,
  -- latest event time seen so far in this partition, in offset order; checkpointed with the offsets, so a
  -- replay after a restore sees exactly the same value for each event
  MAX(event_time) OVER (PARTITION BY kafka_partition ORDER BY proc_time
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS high_mark,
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

CREATE TEMPORARY VIEW on_time AS
SELECT *, TIMESTAMPADD(MINUTE, -MOD(MINUTE(event_time), 5), FLOOR(event_time TO MINUTE)) AS window_start
FROM first_copies
WHERE event_time >= high_mark - INTERVAL '1' HOUR;

CREATE TEMPORARY VIEW pickups_on_time AS
SELECT zone_id, event_time FROM on_time WHERE event_type = 'TRIP_STARTED';

CREATE TEMPORARY VIEW hop_pickups AS
SELECT zone_id, window_start, window_end, window_time, COUNT(*) AS pickups
FROM TABLE(HOP(TABLE pickups_on_time, DESCRIPTOR(event_time), INTERVAL '15' MINUTE, INTERVAL '1' HOUR))
GROUP BY zone_id, window_start, window_end, window_time;

-- the zone's previous 24 hours of windows (the current one taken back out); a quiet window is never emitted, so it
-- counts as zero pickups
CREATE TEMPORARY VIEW with_history AS
SELECT zone_id, window_start, window_end, pickups,
  SUM(pickups) OVER day_before - pickups AS pickups_prev_day,
  MIN(window_start) OVER day_before AS first_in_day
FROM hop_pickups
WINDOW day_before AS (PARTITION BY zone_id ORDER BY window_time RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW);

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

  INSERT INTO lake.silver.zone_demand_5m
  SELECT zone_id, CAST(window_start AS TIMESTAMP(6)),
         COUNT(*) FILTER (WHERE event_type = 'TRIP_STARTED'),
         COUNT(*) FILTER (WHERE event_type = 'TRIP_ENDED'),
         CAST(COALESCE(SUM(CAST(total_amount AS DECIMAL(12, 2))) FILTER (WHERE event_type = 'TRIP_ENDED'), 0) AS DECIMAL(18, 2)),
         MAX(CAST(kafka_timestamp AS TIMESTAMP(6)))
  FROM on_time
  GROUP BY zone_id, window_start;

  INSERT INTO lake.silver.late_events
  SELECT event_id, event_type, event_time, zone_id, CAST(total_amount AS DECIMAL(12, 2)), CAST(high_mark AS TIMESTAMP(6)),
         TIMESTAMPDIFF(MINUTE, event_time, high_mark)
  FROM first_copies
  WHERE event_time < high_mark - INTERVAL '1' HOUR;

  INSERT INTO zone_windows
  SELECT zone_id, window_start, window_end, pickups, pickups_prev_day, first_in_day
  FROM with_history;
END;
