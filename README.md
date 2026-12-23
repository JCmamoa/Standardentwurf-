# Real-Time Streaming Pipeline — Market Telemetry (Crypto/FX)

This project implements an end-to-end streaming pipeline for continuous market tick ingestion (price and volume). It focuses on **low latency**, **resilience**, **deduplication and out-of-order events**, and separates the **real-time view** from **consolidated history**.

The default source is a synthetic event generator that simulates a market API/feed and injects edge cases such as duplicate and out-of-order events, nulls, timezone offsets, negative prices, and malformed payloads. The project runs locally without external credentials while demonstrating failure handling.

> Main stack: **Redpanda (Kafka-compatible)** + **PySpark Structured Streaming** + **DuckDB/Parquet (analytical layers)** + **Streamlit (dashboard and visual alerts)**.

---

## What this project does

- **Low latency:** continuous Kafka ingestion with configurable Structured Streaming micro-batches (10-second trigger by default).
- **Out-of-order events:** `event_time` is extracted from the payload, normalized to UTC, and processed with a **15-minute watermark** by default (10 minutes of accepted lateness plus 5 minutes of future clock skew). Events outside those limits go to the DLQ.
- **Deduplication:** events are deduplicated by `event_id` within the watermark window, consistent with *at-least-once* delivery.
- **Real-time and historical views:**
  - **Real-time:** DuckDB view `v_latest_price`, updated every micro-batch.
  - **Consolidated history:** DuckDB table `gold_market_1m` and a Parquet snapshot of one-minute aggregates per symbol, updated every micro-batch.
- **Dead-Letter Queue (DLQ):** malformed and invalid messages are persisted to Parquet and DuckDB and published to `market_ticks_dlq` with their rejection reason.
- **Observability:** `data/metrics.json` contains execution metrics, Kafka offsets, estimated lag, and DLQ counts.

---

## End-to-end architecture

```mermaid
flowchart LR
    A[Event sources\nSimulator/seed market_ticks\n(or external API)] --> B[Ingestion\nRedpanda/Kafka\ntopic: market_ticks]

    B --> C[PySpark Structured Streaming\nreadStream Kafka]

    C --> D[Raw/Bronze\nParquet append\n(data/bronze)]
    C --> E{Validation + schema}
    E -->|invalid/malformed| F[DLQ\nParquet + DuckDB\ndata/dlq + metrics\n(topic: market_ticks_dlq*)]
    E -->|valid| G[Trusted/Silver\nUTC normalization + event_id dedupe\n+ watermark/out-of-order\nParquet + DuckDB]

    G --> H[Refined/Gold\n1-minute aggregates per symbol\n(avg/min/max/volume/late)\nParquet + DuckDB]

    G --> I[Real-time consumption\nv_latest_price view\nDashboard/alerts]
    H --> J[Historical consumption/BI\nDuckDB warehouse\n+ Parquet snapshot]
    F --> K[Operations/replay\nerror inspection\nreason + raw payload]

    subgraph Observability
      M[data/metrics.json\nlag/throughput/DLQ counts]
    end
    C -.-> M
    G -.-> M
    H -.-> M
    F -.-> M
```

The `market_ticks_dlq` topic is provisioned in `docker-compose.yml`. Rejected messages are published there and also persisted to `data/dlq/` and DuckDB, including their reason and raw payload for inspection or replay. The local write completes before Kafka publishing; a publish failure stops the DLQ query checkpoint so the batch can be retried.

### Why these tools?

| Layer | Tool | Rationale |
|---|---|---|
| Ingestion/broker | **Redpanda (Kafka API)** | Kafka-compatible, lightweight for local Docker use, and decouples producers from consumers. |
| Stream processing | **PySpark Structured Streaming** | Declarative API with Kafka, watermarking, deduplication, time windows, and checkpoints. |
| Local analytics | **Parquet + DuckDB** | Parquet is a portable columnar format; DuckDB provides fast local warehouse queries without a cloud dependency. |
| Visualization | **Streamlit** | A quick way to build a dashboard for real-time data, history, DLQ, and lag. |
| Local orchestration | **Docker Compose** | Starts the messaging infrastructure with one command. |
| Tests | **pytest** | Unit tests for validation/transforms and Spark transformation tests. |

---

## Event data model

```json
{
  "event_id": "uuid",
  "symbol": "BTC-USD",
  "price": 67500.12,
  "volume": 1.25,
  "currency": "USD",
  "source": "simulator",
  "event_time": "2026-01-01T12:00:00Z"
}
```

Required fields: `event_id`, `symbol`, `price`, and `event_time`.  
Validation includes an allowed symbol, a finite numeric price greater than or equal to zero, a timezone-aware ISO-8601 timestamp, and a parseable schema.

---

## Project structure

```text
.
├── docker-compose.yml            # Redpanda, Console, and topic creation
├── Makefile                      # Common up/seed/stream/dashboard/test commands
├── requirements.txt              # Pipeline dependencies
├── requirements-dashboard.txt    # Dashboard dependencies
├── .env.example                  # Environment variable examples
├── scripts/
│   ├── run_local.sh              # Starts infrastructure and prints next steps
│   └── seed.sh                   # Publishes an initial Kafka load
├── src/
│   ├── config.py                 # Paths, Kafka, and watermark settings
│   ├── generator/
│   │   └── producer.py           # Event generator and seed producer
│   ├── streaming/
│   │   ├── transforms.py         # Validation, deduplication, enrichment, aggregation
│   │   └── stream_job.py         # PySpark Structured Streaming job
│   └── dashboard/
│       └── app.py                # Streamlit dashboard
├── tests/
│   ├── test_transforms.py        # Pure Python validation and normalization tests
│   ├── test_producer.py          # Generator edge-case tests
│   └── test_spark_transforms.py  # Spark parsing, deduplication, and Gold tests
└── data/                         # Runtime data (bronze/silver/gold/dlq)
```

---

## Run locally

### Prerequisites

- Docker and Docker Compose
- Python 3.10+ (Python 3.11 recommended)
- Java 17 or 21 for PySpark 3.5.1 (Java 25 is incompatible with the bundled Hadoop libraries)
- Internet access on the first Spark run to download `spark-sql-kafka-0-10_2.12:3.5.1`; Spark downloads it through `spark.jars.packages`.

### 1. Start Redpanda

```bash
docker compose up -d
```

Services:
- External Kafka endpoint: `localhost:19092`
- Redpanda Console: `http://localhost:8080`
- Admin API: `http://localhost:9644`

The `init-topics` service automatically creates `market_ticks` and `market_ticks_dlq`.

### 2. Create a Python environment and install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
pip install -r requirements-dashboard.txt
```

### 3. Start the streaming job

In another terminal with the virtual environment activated:

```bash
python -m src.streaming.stream_job
```

Continuous mode uses `latest` by default, so start the consumer before publishing the seed to avoid skipping existing messages. For a finite run, `--once` defaults to `earliest` and processes available topic data. Existing checkpoints take precedence over starting offsets. Set `KAFKA_STARTING_OFFSETS` to override these defaults.

### 4. Generate events

Publish an initial load of 200 events:

```bash
python -m src.generator.producer --seed 200 --interval 0.05
```

Start a continuous producer (press Ctrl+C to stop):

```bash
python -m src.generator.producer
```

Run in dry-run mode (no Kafka required; prints JSON to stdout):

```bash
python -m src.generator.producer --dry-run --seed 20
```

The job creates or updates:
- `data/bronze/` — raw, parsed valid events
- `data/silver/` — deduplicated, normalized, enriched events
- `data/gold/gold_market_1m.parquet` — current one-minute aggregate snapshot
- `data/dlq/` — invalid payloads and rejection reasons
- `data/warehouse.duckdb` — queryable tables and views
- `data/metrics.json` — pipeline and lag metrics

### 5. Open the dashboard

```bash
streamlit run src/dashboard/app.py
```

The dashboard displays:
- **Real-time:** latest price per symbol (`v_latest_price`)
- **Consolidated history:** Gold aggregates in one-minute windows
- **DLQ:** rejection counts and recent records
- **Lag/consumption:** per-query input rows, throughput, and offsets

### Make targets

```bash
make up        # Start Redpanda
make seed      # Publish 200 events
make producer  # Start the continuous producer
make stream    # Start the Spark job
make stream-once # Process available offsets and exit
make dashboard # Start the dashboard
make test      # Run tests
make down      # Stop infrastructure
```

---

## Resilience and failure handling

### Generated edge cases

The generator intentionally produces:
- **Duplicates:** the same `event_id` is sent more than once.
- **Out-of-order events:** `event_time` is up to 10 minutes old; events over 2 minutes late are marked `is_late`.
- **Clock skew:** timestamps outside the configured limits are sent to the DLQ.
- **Timezone offsets:** non-UTC offsets such as `-03:00` and `+09:00`.
- **Optional nulls:** `volume` or `source` may be absent.
- **Invalid values:** negative prices.
- **Malformed schemas/payloads:** missing required fields, incorrect types, or invalid JSON.

### Pipeline behavior

- **Schema and rule validation:** invalid records do not enter Silver or Gold; they are sent to the **DLQ** with a `dlq_reason`.
- **UTC normalization:** `event_time` is parsed as a timestamp; Silver stores `event_time_utc`.
- **Watermark and deduplication:** events are deduplicated by `event_id` using a 15-minute default watermark (10 minutes maximum lateness plus 5 minutes future skew). Configure `WATERMARK_DELAY`, `MAX_LATE_ARRIVAL_MINUTES`, and `MAX_FUTURE_EVENT_SKEW_MINUTES` together.
- **Out-of-order events:** events within the allowed limit are processed; `is_late` marks events beyond `LATE_EVENT_THRESHOLD_MINUTES` (2 minutes by default). Events outside the accepted window go to the DLQ.
- **Future timestamps:** timestamps more than `MAX_FUTURE_EVENT_SKEW_MINUTES` (5 minutes by default) ahead are rejected so they cannot advance the watermark.
- **Gold aggregates:** update mode keeps the current window visible. An upsert on `window_start+symbol` updates DuckDB and atomically replaces a single Parquet snapshot.
- **Batch retries:** Silver and DLQ data are written under Spark batch-specific directories; retries overwrite the same batch. The Kafka topic/partition/offset key makes DLQ table writes idempotent.
- **Warehouse serialization:** a process-wide lock serializes DuckDB writes from the four streaming queries, preventing concurrent transactions against the same local file.
- **Failure visibility:** Silver and DLQ DuckDB failures are recorded in metrics and re-raised so the corresponding query checkpoint does not advance.
- **Checkpointing:** each query (bronze/silver/gold/dlq) uses its own checkpoint under `data/checkpoints/`.
- **External failures:** the producer configures Kafka retries. Spark uses `failOnDataLoss=false` for local topic recreation. DuckDB sink errors are recorded in metrics and stop the corresponding query so its checkpoint does not advance with a stale snapshot.
- **Warehouse idempotency:** upserts use `event_id` for Silver, `window_start+symbol` for Gold, and `topic+partition+offset` for DLQ.

### What happens if an external API fails?

An external API can replace or feed the producer. In that case:
- The **Kafka broker** decouples the source from processing, allowing consumers to process the available backlog.
- The producer should implement **retry/backoff**, timeouts, and a circuit breaker (an extension point in `src/generator/producer.py`).
- **Checkpoints** allow the pipeline to resume from the correct offset after recovery.
- Malformed source events are routed to the **DLQ** with traceable metadata.

---

## Dead-Letter Queue and lag metrics

### DLQ

- **Storage:** `data/dlq/` (Parquet) and the `dlq_events` table in `data/warehouse.duckdb`.
- **Broker replay:** the `market_ticks_dlq` Kafka topic receives the same records. The key is `topic:partition:offset`, allowing replay consumers to correlate the broker and local records.
- **Contents:** timestamp, reason (`dlq_reason`), raw payload (`raw_value`), and Kafka metadata (topic/partition/offset).
- **Common reasons:** `malformed_json_or_schema`, `missing_event_id`, `invalid_symbol`, `missing_or_invalid_price`, `negative_price`, `missing_or_invalid_event_time`, `future_event_time`, and `event_too_late`.

### Consumption and lag metrics

The job updates `data/metrics.json` with:
- Pipeline status (`running/completed/stopped/failed`)
- Counts (`silver_rows_total`, `gold_rows_total`, `dlq_rows_total`)
- Per-query `numInputRows`, `inputRowsPerSecond`, and `processedRowsPerSecond`
- Kafka source offsets (`startOffset`, `endOffset`, `latestOffset`) and `estimatedLagRows` (per-partition offset difference, when available)

> `estimatedLagRows` estimates the message backlog, not elapsed time. For production, also monitor the consumer group with `kafka-consumer-groups.sh --describe` or the Redpanda Admin API/Console.

---

## Tests

Run the tests (Docker/Kafka are not required; Spark tests are skipped if PySpark is not installed):

```bash
pytest
```

Configure `JAVA_HOME` and `PATH` to use JDK 17 or 21 before running Spark tests.

Test coverage:
- `tests/test_transforms.py`: validation rules (nulls, types, non-finite prices, range, invalid/future/late timestamps) and UTC normalization.
- `tests/test_producer.py`: generated valid and anomalous events (duplicates, timezone offsets, invalid payloads).
- `tests/test_spark_transforms.py`: parsing and valid/DLQ split, starting offsets and lag, `event_id` deduplication, enrichment, and one-minute Gold aggregation with chronological open/close prices.

Synthetic edge-case data is included in the tests and generated by `producer.py`.

---

## Open in VS Code

1. Open the project folder in VS Code (`File > Open Folder...`).
2. Select the virtual environment interpreter `.venv/bin/python` (`Python: Select Interpreter` from the Command Palette).
3. Use the integrated terminal or Make targets.

Suggested terminals:
- Terminal 1: `docker compose up -d`
- Terminal 2: `python -m src.streaming.stream_job`
- Terminal 3: `python -m src.generator.producer`
- Terminal 4: `streamlit run src/dashboard/app.py`

Workspace settings are included under `.vscode/`.

---

## Production extensions

- Use a Schema Registry (Avro/Protobuf) for a stronger schema contract.
- Move Gold to a cloud warehouse or table format (BigQuery/Snowflake/Delta/Iceberg) and use a BI dashboard.
- Add automated alerts for high lag, DLQ rate, or out-of-range prices.
- Export metrics to Prometheus/Grafana for consumer lag, throughput, and end-to-end latency.
