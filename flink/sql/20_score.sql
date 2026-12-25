-- Job 2: score each zone window against the seasonal baseline in force and publish alerts.
--   * input: mobility.zone-windows.v1, written exactly once by the ingest job (10_ingest.sql), read committed only;
--   * baseline: median, spread and the median sum of the 96 previous slots, per zone, day of week (1 = Sunday),
--     15-minute slot and month, looked up in Postgres (loaded by `python -m mobility_lakehouse.anomaly load`) and
--     cached, so Postgres sees each key about once an hour;
--   * level: the zone's pickups over the previous 24 hours / the baseline's, once the zone has been seen for most
--     of a day, clipped to 0.5..2: it absorbs a seasonal shift the baseline has not caught up with yet;
--   * z = (pickups - median x level) / max(sigma x level, sqrt(expected)); a spike or a drop past the threshold,
--     in a zone busy enough to judge, goes to the alerts topic; every window goes to gold.zone_demand_1h.
-- mobility_lakehouse.anomaly has the same method, its evaluation, and the parity check against this job's output.
-- Placeholders in double braces are filled when the job is submitted (mobility_lakehouse.flink.render): the
-- features DB password from .env, the threshold and the volume guard from anomaly/model.json.

SET 'pipeline.name' = 'score-zone-demand';

CREATE TEMPORARY TABLE zone_windows (
  zone_id INT,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  pickups BIGINT,
  pickups_prev_day BIGINT,
  first_in_day TIMESTAMP(3),
  lookup_time AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'mobility.zone-windows.v1',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'properties.group.id' = 'flink-score',
  'properties.isolation.level' = 'read_committed',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'json'
);

CREATE TEMPORARY TABLE zone_baseline (
  zone_id INT,
  dow INT,
  slot INT,
  model_month STRING,
  median DOUBLE,
  sigma DOUBLE,
  prev_day_median DOUBLE,
  PRIMARY KEY (zone_id, dow, slot, model_month) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://catalog-db:5432/features',
  'table-name' = 'zone_baseline',
  'username' = 'iceberg',
  'password' = '{{FEATURES_DB_PASSWORD}}',
  'lookup.cache' = 'PARTIAL',
  'lookup.partial-cache.max-rows' = '200000',
  'lookup.partial-cache.expire-after-write' = '1 h'
);

CREATE TABLE IF NOT EXISTS lake.gold.zone_demand_1h (
  zone_id INT NOT NULL,
  window_start TIMESTAMP(6) NOT NULL,
  window_end TIMESTAMP(6) NOT NULL,
  pickups BIGINT,
  baseline_median DOUBLE,
  level DOUBLE,
  expected DOUBLE,
  z DOUBLE,
  alert_kind STRING,
  scored_at TIMESTAMP(6)
) WITH ('format-version' = '2');

CREATE TEMPORARY TABLE zone_alerts (
  zone_id INT,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  kind STRING,
  pickups BIGINT,
  expected DOUBLE,
  z DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'mobility.zone-alerts.v1',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'format' = 'json',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = 'flink-score-alerts',
  'properties.transaction.timeout.ms' = '600000'
);

CREATE TEMPORARY VIEW enriched AS
SELECT w.zone_id, w.window_start, w.window_end, w.pickups, b.median, b.sigma,
  LEAST(GREATEST(
    CASE WHEN w.first_in_day <= w.window_start - INTERVAL '23' HOUR AND b.prev_day_median > 0
         THEN CAST(w.pickups_prev_day AS DOUBLE) / b.prev_day_median ELSE 1.0 END, 0.5), 2.0) AS level
FROM zone_windows AS w
LEFT JOIN zone_baseline FOR SYSTEM_TIME AS OF w.lookup_time AS b
  ON b.zone_id = w.zone_id
 AND b.dow = CAST(DAYOFWEEK(w.window_start) AS INT)
 AND b.slot = CAST(HOUR(w.window_start) * 4 + MINUTE(w.window_start) / 15 AS INT)
 AND b.model_month = DATE_FORMAT(w.window_start, 'yyyy-MM');

CREATE TEMPORARY VIEW scored AS
SELECT *, (pickups - expected) / GREATEST(sigma * level, SQRT(GREATEST(expected, 1.0))) AS z
FROM (SELECT *, median * level AS expected FROM enriched);

CREATE TEMPORARY VIEW flagged AS
SELECT *,
  CASE WHEN expected >= {{ANOMALY_MIN_MEDIAN}} AND z >= {{ANOMALY_THRESHOLD}} THEN 'spike'
       WHEN expected >= {{ANOMALY_MIN_MEDIAN}} AND z <= -{{ANOMALY_THRESHOLD}} THEN 'drop' END AS alert_kind
FROM scored;

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO lake.gold.zone_demand_1h
  SELECT zone_id, CAST(window_start AS TIMESTAMP(6)), CAST(window_end AS TIMESTAMP(6)), pickups, median, level,
         expected, z, alert_kind, CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6))
  FROM flagged;

  INSERT INTO zone_alerts
  SELECT zone_id, window_start, window_end, alert_kind, pickups, expected, z
  FROM flagged WHERE expected >= {{ANOMALY_MIN_MEDIAN}} AND ABS(z) >= {{ANOMALY_THRESHOLD}};
END;
