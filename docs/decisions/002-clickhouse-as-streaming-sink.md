# ADR 002: ClickHouse as the streaming sink

## Status
Accepted

## Context
We needed an OLAP store that can handle high-frequency inserts from Spark foreachBatch and serve sub-second Grafana queries over the last 1–24 hours.

## Decision
Use ClickHouse with ReplacingMergeTree. It ingests millions of rows/sec, deduplicates on (window_start, location_id), and answers aggregation queries in milliseconds.

## Consequences
- ReplacingMergeTree handles duplicate inserts from Spark retries — exactly-once at the logical level
- TTL clauses auto-expire old data (30 days for aggregations, 7 days for anomalies) — no manual cleanup
- Materialised views (`live_trips_per_minute`) shift aggregation cost to write time, keeping Grafana queries O(1)
- ClickHouse is append-only — updates require ReplacingMergeTree FINAL reads; acceptable for our read patterns
