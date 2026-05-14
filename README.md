# realtime-streaming-system

Real-time NYC Taxi trip event pipeline with sub-minute latency. Simulates ~200 events/sec peak throughput through Kafka → Spark Structured Streaming → ClickHouse with a live Grafana dashboard.

## Architecture

```mermaid
flowchart LR
    subgraph Producer
        EG[Event Generator\ntime-of-day EPS] --> KP[Kafka Producer\nidempotent / snappy]
    end

    subgraph Kafka [Kafka 3.6 - KRaft]
        T1[nyc-taxi-trips\n6 partitions]
        T2[nyc-taxi-anomalies]
        DLQ[nyc-taxi-trips-dlq]
    end

    subgraph Spark [Spark Structured Streaming]
        AGG[trip_aggregator\n5-min tumbling window\n30s micro-batch]
        ANO[anomaly_stream\nfare spike + surge detection]
    end

    subgraph Sink
        CH[(ClickHouse\nReplacingMergeTree)]
        GR[Grafana\nLive Dashboard\n:3000]
    end

    KP --> T1
    T1 --> AGG
    T1 --> ANO
    AGG -->|foreachBatch| CH
    ANO --> T2
    T2 -->|foreachBatch| CH
    CH --> GR
```

## Throughput Profile

| Time of Day | Events/sec | Notes |
|-------------|-----------|-------|
| Peak (7–9, 17–20) | ~200 | Morning/evening rush |
| Midday (10–16) | ~80 | Steady daytime |
| Evening (21–23) | ~40 | Wind-down |
| Late night (1–5) | ~10 | Minimal activity |

## Exactly-Once Semantics

- **Producer → Kafka**: `enable.idempotence=true`, `acks=all`
- **Kafka → Spark**: offset tracking via checkpoint directory
- **Spark → ClickHouse**: `foreachBatch` + `ReplacingMergeTree` deduplication on `(window_start, location_id)`

## Quick Start

**Prerequisites:** Docker Desktop, Make, Python 3.11+

```bash
# Start Kafka, Spark, ClickHouse, Grafana
make up

# In a second terminal — start the event producer
make produce          # ~50 events/sec steady
make produce-burst    # 200 events/sec for 60 seconds

# In a third terminal — start the aggregation job
make aggregate

# Open dashboards
# Grafana:    http://localhost:3000  (admin / grafana)
# Kafka UI:   http://localhost:8082
# Spark UI:   http://localhost:8090
# ClickHouse: http://localhost:8123
```

## Development

```bash
pip install -r requirements-dev.txt
make test
make lint
```

## Repository Layout

```
├── producer/
│   ├── event_generator.py     # Realistic NYC Taxi event simulation
│   └── kafka_producer.py      # Idempotent Kafka producer with DLQ
├── streaming/
│   ├── jobs/
│   │   ├── trip_aggregator.py # 5-min windowed agg → ClickHouse
│   │   └── anomaly_stream.py  # Fare spike + surge zone detection
│   └── utils/
│       ├── spark_session.py   # Streaming SparkSession
│       └── kafka_utils.py     # Schema + Kafka reader
├── sink/
│   └── clickhouse_writer.py   # foreachBatch JDBC writer
├── docker/
│   ├── docker-compose.yml     # Full local stack
│   └── clickhouse-init/       # Schema SQL (auto-applied on start)
├── dashboard/grafana/         # Provisioned datasource + dashboard
├── tests/                     # Unit tests for generator and aggregator
├── docs/decisions/            # ADRs
└── Makefile
```

## Design Decisions

- [ADR 001 — Spark Structured Streaming over Flink](docs/decisions/001-spark-structured-streaming-over-flink.md)
- [ADR 002 — ClickHouse as streaming sink](docs/decisions/002-clickhouse-as-streaming-sink.md)
