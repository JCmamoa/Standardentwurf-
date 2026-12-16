import os
from pathlib import Path

# Base paths
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
DLQ_DIR = DATA_DIR / "dlq"
CHECKPOINT_DIR = DATA_DIR / "checkpoints"
WAREHOUSE_PATH = DATA_DIR / "warehouse.duckdb"
METRICS_PATH = DATA_DIR / "metrics.json"

# Kafka / Redpanda
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "market_ticks")
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "market_ticks_dlq")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "market-streaming-consumer")

# Streaming
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")
MAX_LATE_ARRIVAL_MINUTES = int(os.getenv("MAX_LATE_ARRIVAL_MINUTES", "10"))
LATE_EVENT_THRESHOLD_MINUTES = int(os.getenv("LATE_EVENT_THRESHOLD_MINUTES", "2"))
MAX_FUTURE_EVENT_SKEW_MINUTES = int(os.getenv("MAX_FUTURE_EVENT_SKEW_MINUTES", "5"))
WATERMARK_DELAY = os.getenv(
    "WATERMARK_DELAY",
    f"{MAX_LATE_ARRIVAL_MINUTES + MAX_FUTURE_EVENT_SKEW_MINUTES} minutes",
)

# Producer
PRODUCER_INTERVAL_SECONDS = float(os.getenv("PRODUCER_INTERVAL_SECONDS", "1.0"))
SEED_EVENTS = int(os.getenv("SEED_EVENTS", "0"))  # 0 = infinite

# Dashboard
DASHBOARD_REFRESH_SECONDS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))

# Domain
SYMBOLS = ["BTC-USD", "ETH-USD", "SOL-USD", "EUR-USD"]
VALID_SOURCES = {"exchange_api", "simulator", "seed"}
