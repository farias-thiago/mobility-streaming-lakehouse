-- Streaming vs batch reconciliation, the check that runs in production (no ground truth needed):
-- recomputing the 5-minute windows in batch from bronze must equal what the stream wrote to silver plus the
-- events it set aside as too late. Returns the cells that differ; an empty result means the stream is exact.
WITH keyed AS (
  SELECT zone_id, date_trunc('minute', event_time) - (minute(event_time) % 5) * INTERVAL '1' MINUTE AS window_start,
         event_type, CAST(total_amount AS DECIMAL(12, 2)) AS amount, source
  FROM (
    SELECT zone_id, event_time, event_type, total_amount, 'batch' AS source FROM iceberg.bronze.trip_events
    UNION ALL
    SELECT zone_id, event_time, event_type, total_amount, 'late' FROM iceberg.silver.late_events
  )
),
signed AS (
  -- batch counts positive, late events negative: what remains must equal silver
  SELECT zone_id, window_start,
         sum(CASE WHEN event_type = 'TRIP_STARTED' THEN IF(source = 'batch', 1, -1) ELSE 0 END) AS pickups,
         sum(CASE WHEN event_type = 'TRIP_ENDED' THEN IF(source = 'batch', 1, -1) ELSE 0 END) AS dropoffs,
         sum(CASE WHEN event_type = 'TRIP_ENDED' THEN IF(source = 'batch', amount, -amount) ELSE 0 END) AS revenue
  FROM keyed GROUP BY 1, 2
)
SELECT coalesce(b.zone_id, s.zone_id) AS zone_id, coalesce(b.window_start, s.window_start) AS window_start,
       b.pickups AS batch_pickups, s.pickups AS stream_pickups,
       b.dropoffs AS batch_dropoffs, s.dropoffs AS stream_dropoffs,
       b.revenue AS batch_revenue, s.revenue AS stream_revenue
FROM signed b
FULL OUTER JOIN iceberg.silver.zone_demand_5m s ON b.zone_id = s.zone_id AND b.window_start = s.window_start
WHERE coalesce(b.pickups, 0) <> coalesce(s.pickups, 0)
   OR coalesce(b.dropoffs, 0) <> coalesce(s.dropoffs, 0)
   OR coalesce(b.revenue, 0) <> coalesce(s.revenue, 0)
