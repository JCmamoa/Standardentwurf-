.PHONY: help up down topics seed producer stream dashboard test lint clean

PYTHON?=python3
VENV?=.venv
PIP?=$(VENV)/bin/pip
PY?=$(VENV)/bin/python

help:
	@echo "Targets:"
	@echo "  make venv        - create a virtual environment and install dependencies"
	@echo "  make up          - start Redpanda + Console with Docker Compose"
	@echo "  make down        - stop the containers"
	@echo "  make topics      - create topics (market_ticks, market_ticks_dlq)"
	@echo "  make seed        - publish 200 seed events to Kafka"
	@echo "  make producer    - start the continuous producer (Ctrl+C to stop)"
	@echo "  make stream      - start the PySpark Structured Streaming job"
	@echo "  make stream-once - process available offsets and exit"
	@echo "  make dashboard   - start the Streamlit dashboard"
	@echo "  make test        - run unit tests"
	@echo "  make clean       - remove generated local data (keep .gitkeep)"

venv:
	$(PYTHON) -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -r requirements.txt
	$(PIP) install -r requirements-dashboard.txt

up:
	docker compose up -d

down:
	docker compose down

topics:
	docker compose exec -T redpanda rpk topic create market_ticks -p 3 -r 1 --brokers redpanda:9092 || true
	docker compose exec -T redpanda rpk topic create market_ticks_dlq -p 1 -r 1 --brokers redpanda:9092 || true
	docker compose exec -T redpanda rpk topic list --brokers redpanda:9092

seed:
	$(PY) -m src.generator.producer --seed 200 --interval 0.05

producer:
	$(PY) -m src.generator.producer

stream:
	$(PY) -m src.streaming.stream_job

stream-once:
	$(PY) -m src.streaming.stream_job --once

dashboard:
	$(VENV)/bin/streamlit run src/dashboard/app.py

test:
	$(PY) -m pytest

clean:
	rm -rf data/bronze/* data/silver/* data/gold/* data/dlq/* data/checkpoints data/warehouse.duckdb data/warehouse.duckdb.wal data/metrics.json
	touch data/bronze/.gitkeep data/silver/.gitkeep data/gold/.gitkeep data/dlq/.gitkeep
