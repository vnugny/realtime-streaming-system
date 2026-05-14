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

from kafka import KafkaProducer
from kafka.errors import KafkaError

from producer.event_generator import events_per_second, generate_event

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


def on_send_error(exc: KafkaError, event: dict, producer: KafkaProducer) -> None:
    print(f"[producer] ERROR: {exc} — sending to DLQ")
    try:
        producer.send(DLQ_TOPIC, value={"error": str(exc), "event": event})
    except Exception:
        pass


def run(bootstrap_servers: str, duration_secs: int | None, target_eps: int | None) -> None:
    producer = build_producer(bootstrap_servers)
    sent = 0
    errors = 0
    start = time.monotonic()

    def _shutdown(sig, frame):
        producer.flush()
        elapsed = time.monotonic() - start
        print(f"\n[producer] Sent {sent:,} events in {elapsed:.1f}s "
              f"({sent/elapsed:.0f} eps) — {errors} errors")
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
            producer.send(
                TOPIC,
                key=str(event.pickup_location),   # partition by pickup zone
                value=event.to_dict(),
            )
            sent += 1
        except KafkaError as exc:
            on_send_error(exc, event.to_dict(), producer)
            errors += 1

        if sent % 1000 == 0:
            print(f"[producer] {sent:,} sent  {errors} errors  target={eps} eps")

        if duration_secs and (time.monotonic() - start) >= duration_secs:
            break

        time.sleep(interval)

    producer.flush()
    elapsed = time.monotonic() - start
    print(f"[producer] Done. {sent:,} events in {elapsed:.1f}s ({sent/elapsed:.0f} eps)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:9094")
    parser.add_argument("--duration",      type=int,  default=None, help="Run for N seconds")
    parser.add_argument("--events-per-sec", type=int, default=None, help="Override eps (ignores time-of-day)")
    args = parser.parse_args()
    run(args.bootstrap_servers, args.duration, args.events_per_sec)
