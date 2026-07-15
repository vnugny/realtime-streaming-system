"""
Kafka producer for NYC Taxi trip event simulation.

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

from kafka import KafkaProducer
from kafka.errors import KafkaError

# `python producer/kafka_producer.py` (the documented `make produce`) puts the
# script's own dir on sys.path, not the repo root — so the `producer` package
# would not resolve. Add the repo root explicitly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from producer.event_generator import events_per_second, generate_event  # noqa: E402

TOPIC = "nyc-taxi-trips"
DLQ_TOPIC = "nyc-taxi-trips-dlq"


def build_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        # Exactly-once settings
        acks="all",
        enable_idempotence=True,
        retries=5,
        max_in_flight_requests_per_connection=1,
        compression_type="snappy",
        batch_size=32768,
        linger_ms=10,
    )


def make_errback(payload: dict, producer: KafkaProducer, stats: dict):
    """kafka-python delivers send failures asynchronously on the record future,
    not as a synchronous raise — so DLQ routing has to hang off an errback,
    otherwise a broker-side delivery failure is silently lost."""
    def _errback(exc: Exception) -> None:
        stats["errors"] += 1
        print(f"[producer] delivery failed: {exc} — routing to {DLQ_TOPIC}")
        try:
            producer.send(DLQ_TOPIC, value={"error": str(exc), "event": payload})
        except Exception:
            pass
    return _errback


def run(bootstrap_servers: str, duration_secs: int | None, target_eps: int | None) -> None:
    producer = build_producer(bootstrap_servers)
    stats = {"sent": 0, "errors": 0}
    start = time.monotonic()

    def _report() -> None:
        elapsed = max(time.monotonic() - start, 1e-9)
        print(f"[producer] Sent {stats['sent']:,} events in {elapsed:.1f}s "
              f"({stats['sent']/elapsed:.0f} eps) — {stats['errors']} delivery errors")

    def _shutdown(sig, frame):
        producer.flush()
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
        payload = event.to_dict()
        try:
            future = producer.send(
                TOPIC,
                key=str(event.pickup_location),   # partition by pickup zone
                value=payload,
            )
            future.add_errback(make_errback(payload, producer, stats))
            stats["sent"] += 1
        except KafkaError as exc:
            # Synchronous failures (buffer full, serialization) — route now.
            make_errback(payload, producer, stats)(exc)

        if stats["sent"] % 1000 == 0 and stats["sent"] > 0:
            print(f"[producer] {stats['sent']:,} sent  {stats['errors']} errors  target={eps} eps")

        if duration_secs and (time.monotonic() - start) >= duration_secs:
            break

        time.sleep(interval)

    producer.flush()
    print("[producer] Done.")
    _report()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:9094")
    parser.add_argument("--duration",      type=int,  default=None, help="Run for N seconds")
    parser.add_argument("--events-per-sec", type=int, default=None, help="Override eps (ignores time-of-day)")
    args = parser.parse_args()
    run(args.bootstrap_servers, args.duration, args.events_per_sec)
