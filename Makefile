.PHONY: up down logs ps clean produce produce-burst \
        jobs aggregate anomaly anomaly-sink demo verify test lint

COMPOSE = docker compose -f docker/docker-compose.yml

# ─── Stack lifecycle ─────────────────────────────────────────────────────────
up:                 ## Start the whole stack: Kafka, ClickHouse, Grafana, and the 3 Spark jobs
	$(COMPOSE) up -d
	@echo "Stack up. Grafana http://localhost:3000 (admin/grafana) · Kafka UI http://localhost:8082 · Spark UI http://localhost:8090"
	@echo "Now feed events:  make produce   (or  make demo  for a scripted end-to-end run)"

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f

clean:
	$(COMPOSE) down -v --remove-orphans

# ─── Producer (runs on the host → kafka external listener) ───────────────────
produce:
	python producer/kafka_producer.py \
		--bootstrap-servers localhost:9094 \
		--events-per-sec 50

produce-burst:
	python producer/kafka_producer.py \
		--bootstrap-servers localhost:9094 \
		--events-per-sec 200 \
		--duration 60

# ─── Streaming jobs (run as compose services; these tail their logs) ─────────
jobs:
	$(COMPOSE) logs -f trip-aggregator anomaly-detector anomaly-sink

aggregate:
	$(COMPOSE) logs -f trip-aggregator

anomaly:
	$(COMPOSE) logs -f anomaly-detector

anomaly-sink:
	$(COMPOSE) logs -f anomaly-sink

# ─── End-to-end demo + verification ──────────────────────────────────────────
demo: up            ## Start stack, wait for it, produce a burst, then verify rows landed
	@echo "Waiting 45s for Kafka/ClickHouse/Spark jobs to come up and resolve packages..."
	@sleep 45
	python producer/kafka_producer.py --bootstrap-servers localhost:9094 --events-per-sec 200 --duration 90
	@echo "Waiting 45s for windows to close and flush to ClickHouse..."
	@sleep 45
	@$(MAKE) verify

verify:             ## Assert data actually reached ClickHouse (fails loudly if empty)
	@bash scripts/verify_pipeline.sh

# ─── Dev ─────────────────────────────────────────────────────────────────────
test:
	pytest tests/ -v

lint:
	ruff check producer/ streaming/ sink/ tests/
