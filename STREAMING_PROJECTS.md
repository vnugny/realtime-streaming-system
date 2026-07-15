# Real-Time Streaming Projects

Two end-to-end **real-time data pipelines** built on the same modern streaming
stack. One processes simulated city data; the other processes **live financial
market data**. Together they show the same production pattern applied to two
very different domains.

> 📍 **You are in `realtime-streaming-system` — Project 01 (the foundation).**
> The sibling project applies this same blueprint to a live market feed:
> [**realtime-options-flow**](https://github.com/vnugny/realtime-options-flow).

| | **realtime-streaming-system** ◂ this repo | **realtime-options-flow** |
|---|---|---|
| Domain | NYC taxi trips | Stock **options** trading |
| Data | Simulated (~200 events/sec) | **Real live feed** (Polygon options WebSocket) + synthetic fallback |
| What it answers | "Where are trips surging? Any fare spikes?" | "Where is the options money flowing? Any unusual activity?" |

Both are self-contained: **`git clone` → `make up` → a live dashboard**, no cloud account required.

---

## The problem each solves

Both answer the same class of question — **"what is happening *right now*, and is
anything unusual?"** — which batch pipelines (reporting on yesterday) can't.

- **realtime-streaming-system** — operations teams need live demand and anomaly
  signals (surging zones, fare spikes), not hours-old reports.
- **realtime-options-flow** — the signals traders watch for (large block trades,
  volume surges, put/call skew) are buried in a firehose and only useful within
  seconds.

The hard part in both: doing this at high, bursty throughput while keeping the
numbers **correct through restarts** (exactly-once) — the core streaming
data-engineering problem.

---

## The big idea (in plain English)

A firehose of events — taxi trips, or options trades — arrives many times per
second. We want a **live dashboard** that stays a few seconds behind reality and
flags anything unusual. The data flows through five stages, each a well-known
tool for its job:

```mermaid
flowchart LR
    A[Source<br/>events arrive] --> B[Kafka<br/>the buffer/pipe]
    B --> C[Spark<br/>the calculator]
    C --> D[ClickHouse<br/>the fast database]
    D --> E[Grafana<br/>the dashboard]
```

| Stage | Tool | What it does, simply |
|-------|------|----------------------|
| **1. Source** | a producer | Reads the feed (or generates events) and hands each event off. |
| **2. Buffer** | **Apache Kafka** | A durable pipe that decouples the fast source from slower processing; a restarted consumer resumes where it left off — nothing lost. |
| **3. Compute** | **Spark** (Structured Streaming) | Groups events into per-minute windows and computes running stats + anomalies. |
| **4. Store** | **ClickHouse** | A columnar database built for analytics — millions of rows/sec in, millisecond queries out. |
| **5. Show** | **Grafana** | Live charts, refreshing every ~10 seconds. |

**"Exactly-once" matters:** counts and revenue can't be double-added on a retry.
Each hop guards against duplicates — an idempotent producer, Kafka offset
checkpoints, and a ClickHouse `ReplacingMergeTree` that collapses duplicate rows.

---

## The two projects

### ▸ Project 01 — `realtime-streaming-system` (NYC Taxi) — **this repo**

A streaming pipeline over a simulated NYC taxi trip feed.

- **Producer** generates realistic trip events with time-of-day demand (rush hour ~200/sec, overnight ~10/sec).
- **Spark** computes per 5-minute window per pickup zone: trip count, revenue, average fare/distance. A second job detects **fare spikes** and **surge zones**.
- **Dashboard** shows trips-per-minute, revenue, top zones, and live anomalies.
- **Role:** the reusable template — the Docker stack, exactly-once wiring, and the end-to-end CI test were all debugged here first.

### Project 02 — `realtime-options-flow` (Live Options)

The same pattern on **real options trades** from Polygon's live WebSocket:
per-underlying 1-minute flow (volume, notional $, VWAP, put/call ratio) and
anomalies (large blocks, unusual volume, put/call skew), with OCC option-symbol
parsing and a synthetic mode so it runs keyless.
→ [github.com/vnugny/realtime-options-flow](https://github.com/vnugny/realtime-options-flow)

---

## Implementation in this repo

| Piece | File |
|-------|------|
| Event generator + producer | `producer/event_generator.py`, `producer/kafka_producer.py` |
| Windowed aggregation | `streaming/jobs/trip_aggregator.py` |
| Anomaly detection → Kafka | `streaming/jobs/anomaly_stream.py` |
| Anomaly sink → ClickHouse | `streaming/jobs/anomaly_sink.py` |
| ClickHouse writer | `sink/clickhouse_writer.py` |
| Local stack + schema | `docker/docker-compose.yml`, `docker/clickhouse-init/` |
| Decisions | `docs/decisions/` (ADRs) |

```bash
make up        # Kafka, Spark jobs, ClickHouse, Grafana
make produce   # feed the pipeline
make verify    # prove data reached ClickHouse
# Grafana → http://localhost:3000  (admin / grafana)
```

---

## Side by side

| Aspect | realtime-streaming-system (this repo) | realtime-options-flow |
|--------|---------------------------------------|-----------------------|
| Data source | Simulated generator | Live Polygon WebSocket + synthetic |
| Grouping | 5-min window per taxi zone | 1-min window per underlying |
| Anomalies | Fare spikes, surge zones | Large blocks, unusual volume, put/call skew |
| Domain logic | — | OCC option-symbol parsing, notional |
| Role | The proven template | Real-data application of it |

**Shared under the hood:** Kafka 3.6 (KRaft, no ZooKeeper), Spark 3.5 Structured
Streaming (each job its own container), ClickHouse 24.3 (windowed tables +
materialized views + auto-expiring TTLs), Grafana, an idempotent
`confluent-kafka` producer, Docker Compose, ADRs, and CI that runs an
**end-to-end test proving data reaches ClickHouse**.

---

## What these demonstrate

- **Streaming data engineering** end-to-end: ingest → buffer → stream-process → store → visualize.
- **The core toolset:** Kafka, Spark Structured Streaming, ClickHouse, Grafana, Docker.
- **Correctness discipline:** exactly-once semantics, windowing with watermarks, dedup at the sink.
- **Real-world integration:** the sibling project consumes a live market-data WebSocket, not toy data.
- **Engineering hygiene:** automated tests (incl. a real end-to-end integration test in CI), ADRs, one-command reproducible stacks.
