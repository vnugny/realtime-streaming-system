# ADR 001: Spark Structured Streaming over Apache Flink

## Status
Accepted

## Context
Both Spark Structured Streaming and Apache Flink support exactly-once semantics, windowed aggregations, and Kafka integration. We needed to choose one.

## Decision
Use Spark Structured Streaming. The batch pipeline (Project 1) already uses Spark, so reusing the same runtime reduces operational complexity — one cluster, one image, one set of Delta Lake JARs.

## Consequences
- Micro-batch latency (~30s trigger) is acceptable for our aggregation use case; true per-event latency is not required
- If sub-second latency becomes a requirement, Flink is the natural migration path — the Kafka → ClickHouse topology is identical
- foreachBatch with ReplacingMergeTree gives us exactly-once semantics without Flink's two-phase commit complexity
