"""
Event producer / seed generator for the real-time market telemetry pipeline.

Simulates a continuous stream of crypto/FX price ticks and publishes them to Kafka.
It intentionally injects edge cases (duplicates, out-of-order, nulls, bad payloads,
negative prices, timezone drift) so the pipeline's resilience can be demonstrated.

Usage:
  python -m src.generator.producer              # continuous stream
  python -m src.generator.producer --seed 200   # produce N events then exit
  python -m src.generator.producer --dry-run    # print events to stdout, no Kafka
"""
from __future__ import annotations

import argparse
import json
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    PRODUCER_INTERVAL_SECONDS,
    SEED_EVENTS,
    SYMBOLS,
)

# Base prices used by the simulator (USD)
BASE_PRICES: Dict[str, float] = {
    "BTC-USD": 67500.0,
    "ETH-USD": 3450.0,
    "SOL-USD": 175.0,
    "EUR-USD": 1.08,
}


class MarketEventGenerator:
    """Generates realistic-ish market tick events with controlled anomalies."""

    def __init__(self, seed: Optional[int] = None) -> None:
        self.rng = random.Random(seed)
        self._prices = dict(BASE_PRICES)
        self._last_event: Optional[Dict[str, Any]] = None

    def _next_price(self, symbol: str) -> float:
        # small random walk
        drift = self.rng.uniform(-0.003, 0.003)
        self._prices[symbol] = max(0.0001, self._prices[symbol] * (1 + drift))
        return round(self._prices[symbol], 6)

    def _base_event(self, symbol: Optional[str] = None) -> Dict[str, Any]:
        sym = symbol or self.rng.choice(SYMBOLS)
        return {
            "event_id": str(uuid.uuid4()),
            "symbol": sym,
            "price": self._next_price(sym),
            "volume": round(self.rng.uniform(0.01, 25.0), 6),
            "currency": "USD",
            "source": "simulator",
            "event_time": datetime.now(timezone.utc).isoformat(),
            "ingested_at": None,  # filled by pipeline; kept for schema clarity
        }

    def generate(self) -> Dict[str, Any]:
        """Generate one event, occasionally injecting an edge case."""
        roll = self.rng.random()

        # ~5% malformed payload (missing required fields / wrong type) -> goes to DLQ
        if roll < 0.05:
            return self._malformed_event()

        event = self._base_event()

        # ~5% duplicate of the previous event (same event_id)
        if 0.05 <= roll < 0.10 and self._last_event is not None:
            dup = dict(self._last_event)
            dup["event_time"] = datetime.now(timezone.utc).isoformat()
            # keep same event_id to simulate duplicate delivery
            event = dup

        # ~5% out-of-order event (timestamp in the past)
        elif 0.10 <= roll < 0.15:
            past = datetime.now(timezone.utc) - timedelta(
                seconds=self.rng.randint(30, 300)
            )
            event["event_time"] = past.isoformat()

        # ~3% timezone drift (non-UTC offset) - pipeline should normalize to UTC
        elif 0.15 <= roll < 0.18:
            offset_hours = self.rng.choice([-3, -5, 1, 2, 9])
            tz = timezone(timedelta(hours=offset_hours))
            event["event_time"] = datetime.now(tz).isoformat()
            event["source"] = "exchange_api"

        # ~2% null/missing optional-but-important fields
        elif 0.18 <= roll < 0.20:
            event["volume"] = None
            event["source"] = None

        # ~2% negative price (invalid) -> should be rejected to DLQ/quarantine
        elif 0.20 <= roll < 0.22:
            event["price"] = -abs(event["price"])

        # ~1% extreme future timestamp (clock skew)
        elif 0.22 <= roll < 0.23:
            future = datetime.now(timezone.utc) + timedelta(hours=2)
            event["event_time"] = future.isoformat()

        self._last_event = dict(event)
        return event

    def _malformed_event(self) -> Dict[str, Any]:
        """Return an intentionally broken payload."""
        kind = self.rng.choice(["missing_fields", "bad_type", "not_json_shape", "null_id"])
        if kind == "missing_fields":
            return {"symbol": "BTC-USD"}  # missing event_id, price, event_time
        if kind == "bad_type":
            return {
                "event_id": str(uuid.uuid4()),
                "symbol": "ETH-USD",
                "price": "NOT_A_NUMBER",
                "volume": "oops",
                "currency": "USD",
                "source": "simulator",
                "event_time": datetime.now(timezone.utc).isoformat(),
            }
        if kind == "null_id":
            return {
                "event_id": None,
                "symbol": "SOL-USD",
                "price": 100.0,
                "volume": 1.0,
                "currency": "USD",
                "source": "simulator",
                "event_time": datetime.now(timezone.utc).isoformat(),
            }
        # not_json_shape: a value that is structurally odd but still JSON-serializable
        return {
            "event_id": str(uuid.uuid4()),
            "symbol": 12345,  # wrong type
            "price": 100.0,
            "volume": 1.0,
            "currency": "USD",
            "source": "simulator",
            "event_time": "not-a-timestamp",
        }


def _build_producer(bootstrap_servers: str):
    # Import lazily so --dry-run works without kafka-python installed.
    from kafka import KafkaProducer  # type: ignore

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
        linger_ms=50,
    )


def run(
    bootstrap_servers: str,
    topic: str,
    interval: float,
    max_events: int,
    dry_run: bool = False,
    seed: Optional[int] = None,
) -> int:
    generator = MarketEventGenerator(seed=seed)
    producer = None if dry_run else _build_producer(bootstrap_servers)

    running = True
    produced = 0

    def _stop(_sig, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    mode = "DRY-RUN" if dry_run else f"Kafka {bootstrap_servers} topic={topic}"
    limit = max_events if max_events > 0 else "infinite"
    print(f"[producer] starting ({mode}), interval={interval}s, limit={limit}")

    try:
        while running and (max_events <= 0 or produced < max_events):
            event = generator.generate()
            key = str(event.get("symbol") or "unknown")

            if dry_run:
                print(json.dumps(event, ensure_ascii=False))
            else:
                assert producer is not None
                producer.send(topic, key=key, value=event)

            produced += 1
            if produced % 50 == 0:
                print(f"[producer] produced={produced} last_symbol={key}")

            time.sleep(interval)
    finally:
        if producer is not None:
            producer.flush(timeout=10)
            producer.close()
        print(f"[producer] stopped. total_produced={produced}")

    return produced


def main() -> None:
    parser = argparse.ArgumentParser(description="Market tick event producer / seed generator")
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--interval", type=float, default=PRODUCER_INTERVAL_SECONDS)
    parser.add_argument("--seed", type=int, default=SEED_EVENTS, help="Number of events to produce (0 = infinite)")
    parser.add_argument("--dry-run", action="store_true", help="Print events instead of publishing to Kafka")
    parser.add_argument("--random-seed", type=int, default=None, help="Random seed for reproducible generation")
    args = parser.parse_args()

    run(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        interval=args.interval,
        max_events=args.seed,
        dry_run=args.dry_run,
        seed=args.random_seed,
    )


if __name__ == "__main__":
    main()
