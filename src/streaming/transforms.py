"""
Pure transformation and validation logic for the streaming pipeline.

Kept free of Spark session / Kafka side effects so it can be unit-tested
with plain dicts or small Spark DataFrames.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Any, Dict, Iterable, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config import (
    LATE_EVENT_THRESHOLD_MINUTES,
    MAX_FUTURE_EVENT_SKEW_MINUTES,
    MAX_LATE_ARRIVAL_MINUTES,
    WATERMARK_DELAY,
)

# Schema expected from the producer (bronze/raw contract)
EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), True),
        T.StructField("symbol", T.StringType(), True),
        T.StructField("price", T.DoubleType(), True),
        T.StructField("volume", T.DoubleType(), True),
        T.StructField("currency", T.StringType(), True),
        T.StructField("source", T.StringType(), True),
        T.StructField("event_time", T.StringType(), True),  # ISO-8601 string in raw
        T.StructField("ingested_at", T.StringType(), True),
    ]
)

REQUIRED_FIELDS = ("event_id", "symbol", "price", "event_time")
VALID_SYMBOLS = {"BTC-USD", "ETH-USD", "SOL-USD", "EUR-USD"}
MAX_REASONABLE_PRICE = 1_000_000.0


def parse_and_validate_raw(
    raw_df: DataFrame, kafka_topic: str = "market_ticks"
) -> Tuple[DataFrame, DataFrame]:
    """
    Parse raw Kafka value (JSON string) into typed columns and split into
    valid and invalid (DLQ) DataFrames.

    Returns:
        (valid_df, dlq_df)
    """
    parsed = raw_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )

    json_df = parsed.withColumn("payload", F.from_json(F.col("raw_value"), EVENT_SCHEMA))

    # A record is "parseable" if JSON parsed and produced a struct (not all null)
    parseable = json_df.withColumn(
        "_parsed_ok",
        F.col("payload").isNotNull()
        & (
            F.col("payload.event_id").isNotNull()
            | F.col("payload.symbol").isNotNull()
            | F.col("payload.price").isNotNull()
            | F.col("payload.event_time").isNotNull()
        ),
    )

    # Flatten payload
    flat = parseable.select(
        "kafka_key",
        "raw_value",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "_parsed_ok",
        F.col("payload.event_id").alias("event_id"),
        F.col("payload.symbol").alias("symbol"),
        F.col("payload.price").cast("double").alias("price"),
        F.col("payload.volume").cast("double").alias("volume"),
        F.col("payload.currency").alias("currency"),
        F.col("payload.source").alias("source"),
        F.col("payload.event_time").alias("event_time_raw"),
    )

    # Normalize event_time to UTC timestamp (handles ISO strings with offsets)
    flat = flat.withColumn(
        "event_time",
        F.to_timestamp(F.col("event_time_raw")),
    )
    # If parsing failed, try common fallback (epoch millis as string)
    flat = flat.withColumn(
        "event_time",
        F.when(
            F.col("event_time").isNull() & F.col("event_time_raw").rlike(r"^\d{13}$"),
            F.to_timestamp((F.col("event_time_raw").cast("long") / 1000).cast("timestamp")),
        ).otherwise(F.col("event_time")),
    )
    flat = flat.withColumn(
        "_event_time_has_timezone",
        F.col("event_time_raw").rlike(r"(?i)(z|[+-]\d{2}:\d{2})$")
        | F.col("event_time_raw").rlike(r"^\d{13}$"),
    )

    # Validation rules
    flat = flat.withColumn(
        "_rejection_reason",
        F.when(~F.col("_parsed_ok"), F.lit("malformed_json_or_schema"))
        .when(F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""), F.lit("missing_event_id"))
        .when(F.col("symbol").isNull() | (F.trim(F.col("symbol")) == ""), F.lit("missing_symbol"))
        .when(~F.col("symbol").isin(*sorted(VALID_SYMBOLS)), F.lit("invalid_symbol"))
        .when(F.col("price").isNull(), F.lit("missing_or_invalid_price"))
        .when(
            F.isnan("price")
            | (F.abs(F.col("price")) == F.lit(float("inf"))),
            F.lit("missing_or_invalid_price"),
        )
        .when(F.col("price") < 0, F.lit("negative_price"))
        .when(F.col("price") > F.lit(MAX_REASONABLE_PRICE), F.lit("price_out_of_range"))
        .when(
            F.col("event_time").isNull() | ~F.col("_event_time_has_timezone"),
            F.lit("missing_or_invalid_event_time"),
        )
        .when(
            F.col("event_time")
            > F.current_timestamp()
            + F.expr(f"INTERVAL {MAX_FUTURE_EVENT_SKEW_MINUTES} MINUTES"),
            F.lit("future_event_time"),
        )
        .when(
            F.col("event_time")
            < F.current_timestamp()
            - F.expr(f"INTERVAL {MAX_LATE_ARRIVAL_MINUTES} MINUTES"),
            F.lit("event_too_late"),
        )
        .otherwise(F.lit(None)),
    )

    flat = flat.withColumn("is_valid", F.col("_rejection_reason").isNull())
    flat = flat.withColumn("processing_time", F.current_timestamp())
    flat = flat.withColumn("ingest_date", F.to_date(F.col("processing_time")))

    valid_df = (
        flat.filter(F.col("is_valid"))
        .withColumn("event_time_utc", F.to_utc_timestamp(F.col("event_time"), "UTC"))
        # normalize: ensure we store as UTC timestamp (Spark stores timestamp without tz;
        # to_timestamp already interpreted the offset when present in ISO string)
        .withColumn("event_time_utc", F.col("event_time"))
        .drop(
            "_rejection_reason",
            "is_valid",
            "_parsed_ok",
            "_event_time_has_timezone",
            "event_time",
            "event_time_raw",
        )
    )

    dlq_df = (
        flat.filter(~F.col("is_valid"))
        .withColumn("dlq_reason", F.col("_rejection_reason"))
        .withColumn("dlq_time", F.current_timestamp())
        .select(
            "dlq_time",
            "dlq_reason",
            "kafka_key",
            "raw_value",
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
        )
    )

    return valid_df, dlq_df


def dedupe_events(df: DataFrame, watermark_delay: str = WATERMARK_DELAY) -> DataFrame:
    """
    Deduplicate events by event_id using watermarking.

    This handles duplicate deliveries (at-least-once semantics) and keeps the
    first occurrence within the watermark window. Watermark also bounds state.
    """
    return (
        df.withWatermark("event_time_utc", watermark_delay)
        .dropDuplicates(["event_id"])
    )


def enrich_silver(df: DataFrame) -> DataFrame:
    """Add derived columns for the trusted/silver layer."""
    return (
        df.withColumn("price", F.round(F.col("price"), 8))
        .withColumn(
            "volume",
            F.when(
                F.col("volume").isNull()
                | F.isnan("volume")
                | (F.abs(F.col("volume")) == F.lit(float("inf")))
                | (F.col("volume") < 0),
                F.lit(None).cast("double"),
            ).otherwise(F.round(F.col("volume"), 8)),
        )
        .withColumn("currency", F.coalesce(F.col("currency"), F.lit("USD")))
        .withColumn("source", F.coalesce(F.col("source"), F.lit("unknown")))
        .withColumn("event_date", F.to_date(F.col("event_time_utc")))
        .withColumn("event_hour", F.date_trunc("hour", F.col("event_time_utc")))
        .withColumn(
            "is_late",
            F.col("processing_time")
            > (
                F.col("event_time_utc")
                + F.expr(f"INTERVAL {LATE_EVENT_THRESHOLD_MINUTES} MINUTES")
            ),
        )
        .withColumn("latency_seconds", F.col("processing_time").cast("long") - F.col("event_time_utc").cast("long"))
    )


def aggregate_gold(df: DataFrame) -> DataFrame:
    """
    Compute real-time aggregates per symbol over 1-minute tumbling windows.

    This is the "refined/gold" view used by dashboards/alerts.
    """
    return (
        df.withWatermark("event_time_utc", WATERMARK_DELAY)
        .groupBy(
            F.window(F.col("event_time_utc"), "1 minute").alias("window"),
            F.col("symbol"),
        )
        .agg(
            F.count("*").alias("event_count"),
            F.round(F.avg("price"), 8).alias("avg_price"),
            F.round(F.min("price"), 8).alias("min_price"),
            F.round(F.max("price"), 8).alias("max_price"),
            F.round(
                F.min_by(
                    "price",
                    F.struct(F.col("event_time_utc"), F.col("event_id")),
                ),
                8,
            ).alias("open_price"),
            F.round(
                F.max_by(
                    "price",
                    F.struct(F.col("event_time_utc"), F.col("event_id")),
                ),
                8,
            ).alias("close_price"),
            F.round(F.sum(F.coalesce(F.col("volume"), F.lit(0.0))), 8).alias("total_volume"),
            F.sum(F.when(F.col("is_late"), 1).otherwise(0)).alias("late_event_count"),
            F.max("processing_time").alias("last_processed_at"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "symbol",
            "event_count",
            "avg_price",
            "min_price",
            "max_price",
            "open_price",
            "close_price",
            "total_volume",
            "late_event_count",
            "last_processed_at",
        )
    )


# ---------------------------------------------------------------------------
# Pure-Python helpers used by unit tests (no Spark required)
# ---------------------------------------------------------------------------

def validate_event_dict(event: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """
    Validate a single event dict using the same rules as the Spark pipeline.
    Useful for lightweight unit tests and for the producer-side sanity checks.
    """
    if not isinstance(event, dict):
        return False, "malformed_json_or_schema"

    event_id = event.get("event_id")
    if event_id is None or (isinstance(event_id, str) and not event_id.strip()):
        return False, "missing_event_id"
    if not isinstance(event_id, str):
        return False, "missing_event_id"

    symbol = event.get("symbol")
    if symbol is None or (isinstance(symbol, str) and not symbol.strip()):
        return False, "missing_symbol"
    if not isinstance(symbol, str) or symbol not in VALID_SYMBOLS:
        return False, "invalid_symbol"

    price = event.get("price")
    if price is None or isinstance(price, bool) or not isinstance(price, (int, float)):
        return False, "missing_or_invalid_price"
    try:
        numeric_price = float(price)
    except (OverflowError, TypeError, ValueError):
        return False, "missing_or_invalid_price"
    if not isfinite(numeric_price):
        return False, "missing_or_invalid_price"
    if numeric_price < 0:
        return False, "negative_price"
    if numeric_price > MAX_REASONABLE_PRICE:
        return False, "price_out_of_range"

    event_time = event.get("event_time")
    if event_time is None or not isinstance(event_time, str) or not event_time.strip():
        return False, "missing_or_invalid_event_time"
    try:
        # Accept ISO-8601; fromisoformat handles offsets in Python 3.11+
        dt = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            # treat naive as invalid for this pipeline (ambiguous)
            return False, "missing_or_invalid_event_time"
        if dt.astimezone(timezone.utc) > datetime.now(timezone.utc) + timedelta(
            minutes=MAX_FUTURE_EVENT_SKEW_MINUTES
        ):
            return False, "future_event_time"
        if dt.astimezone(timezone.utc) < datetime.now(timezone.utc) - timedelta(
            minutes=MAX_LATE_ARRIVAL_MINUTES
        ):
            return False, "event_too_late"
    except (TypeError, ValueError):
        return False, "missing_or_invalid_event_time"

    return True, None


def normalize_event_dict(event: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize an event dict (UTC time, defaults) - pure Python mirror of silver enrichment."""
    out = dict(event)
    # normalize time to UTC ISO
    dt = datetime.fromisoformat(str(out["event_time"]).replace("Z", "+00:00"))
    out["event_time_utc"] = dt.astimezone(timezone.utc).isoformat()
    out["price"] = round(float(out["price"]), 8)
    vol = out.get("volume")
    if vol is None:
        out["volume"] = None
    else:
        try:
            v = float(vol)
        except (OverflowError, TypeError, ValueError):
            out["volume"] = None
        else:
            out["volume"] = None if not isfinite(v) or v < 0 else round(v, 8)
    out["currency"] = out.get("currency") or "USD"
    out["source"] = out.get("source") or "unknown"
    return out
