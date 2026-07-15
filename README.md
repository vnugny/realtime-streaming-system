# realtime-streaming-system

Real-time NYC Taxi trip-event pipeline — **Kafka → Spark Structured Streaming →
ClickHouse → Grafana** — with sub-minute latency and live anomaly detection.

> **Part of a two-project real-time streaming series.** This repo is **Project 01
> (the foundation)**; its sibling [**realtime-options-flow**](https://github.com/vnugny/realtime-options-flow)
> applies the same blueprint to a live options market feed. Consolidated
> overview: **[STREAMING_PROJECTS.md](STREAMING_PROJECTS.md)**.

---

## What it is

A streaming pipeline that ingests a high-rate feed of **simulated NYC taxi
trips** (~200 events/sec at peak), computes rolling per-zone statistics, detects
anomalies, and drives a **live Grafana dashboard** that stays seconds behind the
data. It runs end-to-end from a clean clone with one command — no cloud account.

| | **realtime-streaming-system** ◂ this repo | **realtime-options-flow** |
|---|---|---|
| Domain | NYC taxi trips | Stock options trading |
| Data | Simulated (~200 events/sec) | Live Polygon options WebSocket + synthetic |
| Answers | "Where are trips surging? Any fare spikes?" | "Where's the options money flowing? Any unusual activity?" |

---

## Why it exists

**The problem it solves.** Operations teams need to know *what's happening right
now* — where trip demand is surging, where fares are spiking — not read a batch
report hours later. Batch pipelines answer "what happened yesterday"; a streaming
pipeline answers "what's happening in the last minute." The hard part is doing
that at high, bursty event rates while keeping the aggregates **correct when a
component restarts** — no double-counted trips or revenue. That combination
(real-time + high-throughput + exactly-once) is the core streaming-data problem
this project is built around.

- **Why this stack:** each tool does one job well — Kafka buffers and decouples,
  Spark computes windowed stats, ClickHouse serves analytics in milliseconds,
  Grafana visualizes. Together they're the standard modern streaming toolchain.
- **Why "exactly-once" matters:** counts and revenue must not be double-added
  when a component retries. Guaranteed across three hops — an idempotent
  producer, Kafka offset checkpoints, and a ClickHouse `ReplacingMergeTree` that
  collapses duplicate rows.
- **What it demonstrates:** end-to-end streaming (ingest → buffer → process →
  store → visualize), exactly-once semantics, windowing with watermarks,
  containerized reproducibility, and CI that runs a real end-to-end test.

---

## How it works

Every event travels five stages, each a tool chosen for one job:

| Stage | Tool | What it does |
|-------|------|--------------|
| Source | producer | Generates trip events with realistic time-of-day demand. |
| Buffer | **Kafka** (KRaft) | Durable pipe; a restarted consumer resumes where it left off. |
| Compute | **Spark** Structured Streaming | 5-min windows per pickup zone; anomaly rules. |
| Store | **ClickHouse** | Columnar analytics DB; millions of rows/sec in, ms queries out. |
| Show | **Grafana** | Live charts, ~10s refresh. |

```mermaid
flowchart LR
    subgraph Producer
        EG[Event Generator<br/>time-of-day EPS] --> KP[Kafka Producer<br/>idempotent / snappy]
    end
    subgraph Kafka [Kafka 3.6 - KRaft]
        T1[nyc-taxi-trips<br/>6 partitions]
        T2[nyc-taxi-anomalies]
        DLQ[nyc-taxi-trips-dlq]
    end
    subgraph Spark [Spark Structured Streaming]
        AGG[trip_aggregator<br/>5-min window]
        ANO[anomaly_stream<br/>fare spike + surge]
    end
    subgraph Sink
        CH[(ClickHouse<br/>ReplacingMergeTree)]
        GR[Grafana<br/>:3000]
    end
    KP --> T1
    T1 --> AGG
    T1 --> ANO
    AGG -->|foreachBatch| CH
    ANO --> T2
    T2 -->|foreachBatch| CH
    CH --> GR
```

**What Spark computes:** per 5-minute window per pickup zone — trip count,
revenue, average fare and distance. A second job flags **fare spikes** (a fare
far above its zone's window average) and **surge zones** (trip volume far above
baseline), publishing them to a Kafka topic that a sink lands in ClickHouse.

**Simulated throughput** mirrors real demand: ~200/sec at rush hour (7–9, 17–20),
~80 midday, ~10 overnight.

---

## How to run

**Prerequisites:** Docker Desktop, Make, Python 3.11+

```bash
make up            # Kafka, ClickHouse, Grafana, and the 3 Spark jobs (already consuming)
make produce       # feed the pipeline (~50/sec); make produce-burst for 200/sec
make jobs          # watch the streaming jobs (or make aggregate / anomaly / anomaly-sink)
make verify        # prove data reached ClickHouse end-to-end
make demo          # scripted: up → burst → verify

# UIs
# Grafana:    http://localhost:3000  (admin / grafana)
# Kafka UI:   http://localhost:8082
# Spark UI:   http://localhost:8090 (aggregator) · 8091 (anomaly)
# ClickHouse: http://localhost:8123
```

```bash
# Development
pip install -r requirements-dev.txt
make test          # unit + Spark transform tests
make lint
```

---

## Repository layout

```
├── producer/
│   ├── event_generator.py     # realistic NYC taxi event simulation
│   └── kafka_producer.py      # idempotent confluent-kafka producer with DLQ
├── streaming/
│   ├── jobs/
│   │   ├── trip_aggregator.py # 5-min windowed agg → ClickHouse
│   │   ├── anomaly_stream.py  # fare spike + surge zone detection → Kafka
│   │   └── anomaly_sink.py    # nyc-taxi-anomalies topic → ClickHouse
│   └── utils/                 # SparkSession + Kafka schema/reader
├── sink/clickhouse_writer.py  # foreachBatch JDBC writer
├── docker/                    # compose stack, ClickHouse schema, create-topics.sh
├── dashboard/grafana/         # provisioned datasource + dashboard
├── scripts/verify_pipeline.sh # end-to-end ClickHouse assertion
├── tests/                     # unit + Spark transform tests
├── docs/decisions/            # ADRs
└── Makefile
```

## Design decisions

- [ADR 001 — Spark Structured Streaming over Flink](docs/decisions/001-spark-structured-streaming-over-flink.md)
- [ADR 002 — ClickHouse as streaming sink](docs/decisions/002-clickhouse-as-streaming-sink.md)
- [ADR 003 — Per-job Spark drivers in local mode](docs/decisions/003-per-job-spark-drivers.md)

See also **[DEPLOYMENT.md](DEPLOYMENT.md)** for the deploy runbook.
