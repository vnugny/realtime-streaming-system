#!/usr/bin/env bash
# Create the pipeline's Kafka topics. Run by the kafka-init service once the
# broker is healthy. Robust on purpose: waits until the broker actually accepts
# admin operations, creates idempotently, then VERIFIES the topics exist and
# exits non-zero if not — so a silent creation failure can't let downstream
# jobs start against a broker with no topics.
set -euo pipefail

BROKER="${BROKER:-kafka:9092}"

echo "[kafka-init] waiting for broker admin readiness at ${BROKER}..."
for i in $(seq 1 30); do
  if kafka-topics.sh --bootstrap-server "$BROKER" --list >/dev/null 2>&1; then
    echo "[kafka-init] broker ready"; break
  fi
  echo "[kafka-init]   not ready ($i)"; sleep 3
done

create() {
  echo "[kafka-init] creating topic $1 (partitions=$2)"
  kafka-topics.sh --bootstrap-server "$BROKER" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 "${@:3}"
}

create nyc-taxi-trips 6 --config retention.ms=86400000
create nyc-taxi-anomalies 3
create nyc-taxi-trips-dlq 2

echo "[kafka-init] topics now present:"
kafka-topics.sh --bootstrap-server "$BROKER" --list

# Fail loudly if the primary topic somehow didn't get created.
kafka-topics.sh --bootstrap-server "$BROKER" --list | grep -qx nyc-taxi-trips
echo "[kafka-init] OK"
