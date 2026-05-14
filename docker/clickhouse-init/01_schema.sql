CREATE DATABASE IF NOT EXISTS streaming;

-- 5-minute windowed trip aggregations per pickup zone
CREATE TABLE IF NOT EXISTS streaming.trip_aggregations
(
    window_start      DateTime,
    window_end        DateTime,
    location_id       Int32,
    trip_count        Int64,
    total_fare        Float64,
    avg_fare          Float64,
    avg_distance      Float64,
    total_passengers  Int64,
    inserted_at       DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (window_start, location_id)
TTL window_start + INTERVAL 30 DAY;

-- Real-time anomaly events
CREATE TABLE IF NOT EXISTS streaming.anomalies
(
    window_start    DateTime,
    location_id     Int32,
    anomaly_type    String,
    observed_value  Float64,
    expected_value  Float64,
    severity        String,
    detected_at     DateTime
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (detected_at, location_id, anomaly_type)
TTL window_start + INTERVAL 7 DAY;

-- Materialised view: live trips-per-minute by zone (last 1 hour)
CREATE MATERIALIZED VIEW IF NOT EXISTS streaming.live_trips_per_minute
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMMDD(minute)
ORDER BY (minute, location_id)
AS
SELECT
    toStartOfMinute(window_start) AS minute,
    location_id,
    sum(trip_count)               AS trips
FROM streaming.trip_aggregations
GROUP BY minute, location_id;
