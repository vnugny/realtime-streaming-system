"""
Kafka producer for NYC Taxi trip event simulation.

Uses confluent-kafka (librdkafka) rather than kafka-python: the exactly-once
story depends on an idempotent producer, and kafka-python does not implement
`enable.idempotence`. librdkafka does — and enforces its prerequisites
(acks=all, retries>0, max.in.flight<=5) automatically.

Usage:
    python producer/kafka_producer.py --bootstrap-servers localhost:9094 --duration 60
    python producer/kafka_producer.py --bootstrap-servers localhost:9094 --events-per-sec 100
"""
import argparse
import json
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import KafkaException, Producer

# `python producer/kafka_producer.py` (the documented `make produce`) puts the
# script's own dir on sys.path, not the repo root — so the `producer` package
# would not resolve. Add the repo root explicitly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from producer.event_generator import events_per_second, generate_event  # noqa: E402

TOPIC = "nyc-taxi-trips"
DLQ_TOPIC = "nyc-taxi-trips-dlq"


def build_producer(bootstrap_servers: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap_servers,
        # Exactly-once producer. librdkafka forces acks=all, retries>0 and
        # max.in.flight<=5 when idempotence is enabled, so no duplicates or
        # reorders on retry.
        "enable.idempotence": True,
        "compression.type": "snappy",
        "linger.ms": 10,
        "batch.size": 32768,
    })


def make_delivery_cb(producer: Producer, stats: dict):
    """Delivery reports arrive asynchronously; route permanent failures to the
    DLQ so nothing is silently dropped."""
    def _cb(err, msg) -> None:
        if err is not None:
            stats["errors"] += 1
            print(f"[producer] delivery failed: {err} — routing to {DLQ_TOPIC}")
            try:
                producer.produce(DLQ_TOPIC, value=json.dumps({"error": str(err)}).encode("utf-8"))
            except Exception:
                pass
        else:
            stats["delivered"] += 1
    return _cb


def _emit(producer: Producer, event, on_delivery) -> None:
    producer.produce(
        TOPIC,
        key=str(event.pickup_location),                 # partition by pickup zone
        value=json.dumps(event.to_dict()).encode("utf-8"),
        on_delivery=on_delivery,
    )


def run(bootstrap_servers: str, duration_secs: int | None, target_eps: int | None) -> None:
    producer = build_producer(bootstrap_servers)
    stats = {"sent": 0, "delivered": 0, "errors": 0}
    start = time.monotonic()
    delivery_cb = make_delivery_cb(producer, stats)

    def _report() -> None:
        elapsed = max(time.monotonic() - start, 1e-9)
        print(f"[producer] produced {stats['sent']:,} in {elapsed:.1f}s "
              f"({stats['sent']/elapsed:.0f} eps) — delivered {stats['delivered']:,}, "
              f"{stats['errors']} errors")

    def _shutdown(sig, frame):
        producer.flush(10)
        print()
        _report()
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    print(f"[producer] Starting → topic={TOPIC}  servers={bootstrap_servers}")

    while True:
        now = datetime.now(timezone.utc)
        eps = target_eps or events_per_second(now.hour)
        interval = 1.0 / eps

        event = generate_event()
        try:
            _emit(producer, event, delivery_cb)
            stats["sent"] += 1
        except BufferError:
            # Local queue full — serve delivery callbacks to drain, then retry.
            producer.poll(0.5)
            _emit(producer, event, delivery_cb)
            stats["sent"] += 1
        except KafkaException as exc:
            # Transient at startup (e.g. topic metadata not yet propagated).
            # Back off briefly rather than crash the run.
            print(f"[producer] transient produce error: {exc} — retrying")
            producer.poll(0.5)
            continue

        producer.poll(0)   # serve queued delivery callbacks

        if stats["sent"] % 1000 == 0 and stats["sent"] > 0:
            print(f"[producer] {stats['sent']:,} produced  {stats['errors']} errors  target={eps} eps")

        if duration_secs and (time.monotonic() - start) >= duration_secs:
            break

        time.sleep(interval)

    producer.flush(15)
    print("[producer] Done.")
    _report()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:9094")
    parser.add_argument("--duration",      type=int,  default=None, help="Run for N seconds")
    parser.add_argument("--events-per-sec", type=int, default=None, help="Override eps (ignores time-of-day)")
    args = parser.parse_args()
    run(args.bootstrap_servers, args.duration, args.events_per_sec)
