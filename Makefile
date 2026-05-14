.PHONY: up down logs clean produce aggregate anomaly test lint

COMPOSE = docker compose -f docker/docker-compose.yml

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

clean:
	$(COMPOSE) down -v --remove-orphans

# ─── Producer ────────────────────────────────────────────────────────────────
produce:
	python producer/kafka_producer.py \
		--bootstrap-servers localhost:9094 \
		--events-per-sec 50

produce-burst:
	python producer/kafka_producer.py \
		--bootstrap-servers localhost:9094 \
		--events-per-sec 200 \
		--duration 60

# ─── Streaming jobs ──────────────────────────────────────────────────────────
aggregate:
	spark-submit \
		--master spark://localhost:7077 \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,com.clickhouse:clickhouse-jdbc:0.6.0 \
		streaming/jobs/trip_aggregator.py \
		--kafka-servers localhost:9094

anomaly:
	spark-submit \
		--master spark://localhost:7077 \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
		streaming/jobs/anomaly_stream.py \
		--kafka-servers localhost:9094

# ─── Dev ─────────────────────────────────────────────────────────────────────
test:
	pytest tests/ -v

lint:
	ruff check producer/ streaming/ sink/ tests/
