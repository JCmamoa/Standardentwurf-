"""
PySpark Structured Streaming job.

Consumes market tick events from Kafka (Redpanda), validates/splits them,
and writes:
  - bronze: raw parsed events (append, parquet)
  - silver: validated, deduped, enriched events (batch-id parquet + DuckDB)
  - gold:   finalized 1-minute aggregates per symbol (batch-id parquet + DuckDB)
  - dlq:    invalid/malformed records (batch-id parquet + DuckDB) for inspection/replay

It also maintains a small metrics JSON file for observability (lag/throughput/errors).

Usage:
  python -m src.streaming.stream_job
  python -m src.streaming.stream_job --once   # run available data then stop (useful for tests)
"""
from __future__ import annotations

import argparse
import json
import os
import threading
import time
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Any, Dict

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from src.config import (
    BRONZE_DIR,
    CHECKPOINT_DIR,
    DLQ_DIR,
    GOLD_DIR,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_DLQ_TOPIC,
    KAFKA_TOPIC,
    METRICS_PATH,
    SILVER_DIR,
    TRIGGER_INTERVAL,
    WAREHOUSE_PATH,
    WATERMARK_DELAY,
)
from src.streaming.transforms import (
    aggregate_gold,
    dedupe_events,
    enrich_silver,
    parse_and_validate_raw,
)

_METRICS_LOCK = threading.Lock()
_WAREHOUSE_LOCK = threading.Lock()

try:
    import fcntl
except ImportError:
    fcntl = None


def _starting_offsets(once: bool) -> str:
    return os.getenv("KAFKA_STARTING_OFFSETS", "earliest" if once else "latest")


def _flatten_offsets(value: Any) -> Dict[str, int]:
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, dict):
        return {}
    flattened: Dict[str, int] = {}
    for topic, partitions in value.items():
        if not isinstance(partitions, dict):
            continue
        for partition, offset in partitions.items():
            try:
                flattened[f"{topic}:{partition}"] = int(offset)
            except (TypeError, ValueError):
                continue
    return flattened


def _estimate_kafka_lag(end_offset: Any, latest_offset: Any) -> int | None:
    consumed = _flatten_offsets(end_offset)
    latest = _flatten_offsets(latest_offset)
    common_partitions = consumed.keys() & latest.keys()
    if not common_partitions:
        return None
    return sum(max(0, latest[p] - consumed[p]) for p in common_partitions)


def _export_gold_snapshot(con: Any, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = output_path.with_name(f".{output_path.stem}.tmp{output_path.suffix}")
    temporary_path.unlink(missing_ok=True)
    escaped_path = str(temporary_path).replace("'", "''")
    con.execute(
        f"""
        COPY (
            SELECT * FROM gold_market_1m
            ORDER BY window_start, symbol
        ) TO '{escaped_path}' (FORMAT PARQUET)
        """
    )
    temporary_path.replace(output_path)


def build_spark(app_name: str = "market-streaming-pipeline") -> SparkSession:
    """Create a SparkSession configured for local Kafka streaming."""
    # kafka package for Spark 3.5.x / Scala 2.12
    kafka_pkg = os.getenv(
        "SPARK_KAFKA_PACKAGE",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    )
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.jars.packages", kafka_pkg)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.streaming.schemaInference", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # avoid many tiny files in local dev
        .config("spark.sql.parquet.compression.codec", "snappy")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def _ensure_dirs() -> None:
    for p in [BRONZE_DIR, SILVER_DIR, GOLD_DIR, DLQ_DIR, CHECKPOINT_DIR]:
        Path(p).mkdir(parents=True, exist_ok=True)


def _write_metrics(update: Dict[str, Any]) -> None:
    """Atomically merge-update the metrics JSON file."""
    with _METRICS_LOCK:
        lock_handle = None
        if fcntl is not None:
            lock_handle = METRICS_PATH.with_suffix(".lock").open("a+", encoding="utf-8")
            fcntl.flock(lock_handle, fcntl.LOCK_EX)

        try:
            metrics: Dict[str, Any] = {}
            if METRICS_PATH.exists():
                metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))
            metrics.update(update)
            metrics["updated_at"] = datetime.now(timezone.utc).isoformat()
            tmp = METRICS_PATH.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(metrics, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )
            tmp.replace(METRICS_PATH)
        finally:
            if lock_handle is not None:
                fcntl.flock(lock_handle, fcntl.LOCK_UN)
                lock_handle.close()


def _build_dlq_producer(bootstrap_servers: str):
    import kafka  # type: ignore

    return kafka.KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
    )


def _publish_dlq_records(
    records: list[Dict[str, Any]],
    producer: Any,
    topic: str,
) -> None:
    """Publish DLQ records with explicit per-message delivery checks."""
    for record in records:
        key = (
            f"{record.get('topic')}:{record.get('partition')}:"
            f"{record.get('offset')}"
        )
        future = producer.send(topic, key=key, value=record)
        future.get(timeout=10)
    producer.flush(timeout=10)


def _upsert_gold_to_duckdb(batch_df: DataFrame, batch_id: int) -> None:
    """
    foreachBatch sink: persist gold micro-batch to parquet (for Spark readers)
    and upsert into DuckDB (for the dashboard/BI).

    This keeps the warehouse idempotent on (window_start, symbol).
    """
    if batch_df.isEmpty():
        return

    # Serialize local warehouse writes across the four streaming queries.
    try:
        import duckdb  # type: ignore

        pdf = batch_df.toPandas()
        with _WAREHOUSE_LOCK:
            con = duckdb.connect(str(WAREHOUSE_PATH))
            try:
                con.execute(
                    """
                    CREATE TABLE IF NOT EXISTS gold_market_1m (
                        window_start TIMESTAMP,
                        window_end TIMESTAMP,
                        symbol VARCHAR,
                        event_count BIGINT,
                        avg_price DOUBLE,
                        min_price DOUBLE,
                        max_price DOUBLE,
                        open_price DOUBLE,
                        close_price DOUBLE,
                        total_volume DOUBLE,
                        late_event_count BIGINT,
                        last_processed_at TIMESTAMP
                    )
                    """
                )
                con.register("batch_df", pdf)
                con.execute("BEGIN TRANSACTION")
                try:
                    con.execute(
                        """
                        DELETE FROM gold_market_1m
                        WHERE EXISTS (
                            SELECT 1 FROM batch_df b
                            WHERE gold_market_1m.window_start = b.window_start
                              AND gold_market_1m.symbol = b.symbol
                        )
                        """
                    )
                    con.execute(
                        """
                        INSERT INTO gold_market_1m
                        SELECT window_start, window_end, symbol, event_count, avg_price,
                               min_price, max_price, open_price, close_price, total_volume,
                               late_event_count, last_processed_at
                        FROM batch_df
                        """
                    )
                    con.execute("COMMIT")
                except Exception:
                    con.execute("ROLLBACK")
                    raise

                _export_gold_snapshot(con, GOLD_DIR / "gold_market_1m.parquet")
                total = con.execute("SELECT COUNT(*) FROM gold_market_1m").fetchone()[0]
            finally:
                con.close()
            _write_metrics(
                {
                    "last_gold_batch_id": batch_id,
                    "last_gold_batch_rows": int(len(pdf)),
                    "gold_rows_total": int(total),
                    "last_gold_write_at": datetime.now(timezone.utc).isoformat(),
                }
            )
    except Exception as exc:
        _write_metrics(
            {
                "last_gold_duckdb_error": str(exc),
                "last_gold_duckdb_error_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        raise


def _write_silver_batch(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink for silver: parquet + DuckDB latest-state table."""
    if batch_df.isEmpty():
        return

    (
        batch_df.write.mode("overwrite")
        .partitionBy("symbol")
        .parquet(str(SILVER_DIR / f"batch_id={batch_id}"))
    )

    try:
        import duckdb  # type: ignore

        pdf = batch_df.toPandas()
        with _WAREHOUSE_LOCK:
            con = duckdb.connect(str(WAREHOUSE_PATH))
            try:
                con.execute(
                    """
                    CREATE TABLE IF NOT EXISTS silver_ticks (
                        event_id VARCHAR,
                        symbol VARCHAR,
                        price DOUBLE,
                        volume DOUBLE,
                        currency VARCHAR,
                        source VARCHAR,
                        event_time_utc TIMESTAMP,
                        processing_time TIMESTAMP,
                        event_date DATE,
                        event_hour TIMESTAMP,
                        is_late BOOLEAN,
                        latency_seconds BIGINT,
                        kafka_key VARCHAR,
                        topic VARCHAR,
                        partition INTEGER,
                        "offset" BIGINT
                    )
                    """
                )
                con.register("silver_batch", pdf)
                con.execute("BEGIN TRANSACTION")
                try:
                    con.execute(
                        """
                        DELETE FROM silver_ticks
                        WHERE event_id IN (SELECT event_id FROM silver_batch)
                        """
                    )
                    con.execute(
                        """
                        INSERT INTO silver_ticks
                        SELECT event_id, symbol, price, volume, currency, source,
                               event_time_utc, processing_time, event_date, event_hour,
                               is_late, latency_seconds, kafka_key, topic, partition, "offset"
                        FROM silver_batch
                        """
                    )
                    con.execute(
                        """
                        CREATE OR REPLACE VIEW v_latest_price AS
                        SELECT * EXCLUDE (rn) FROM (
                            SELECT *, ROW_NUMBER() OVER (
                                PARTITION BY symbol ORDER BY event_time_utc DESC
                            ) AS rn
                            FROM silver_ticks
                        ) WHERE rn = 1
                        """
                    )
                    con.execute("COMMIT")
                except Exception:
                    con.execute("ROLLBACK")
                    raise
                total = con.execute("SELECT COUNT(*) FROM silver_ticks").fetchone()[0]
            finally:
                con.close()
            _write_metrics(
                {
                    "last_silver_batch_id": batch_id,
                    "last_silver_batch_rows": int(len(pdf)),
                    "silver_rows_total": int(total),
                    "last_silver_write_at": datetime.now(timezone.utc).isoformat(),
                }
            )
    except Exception as exc:
        _write_metrics(
            {
                "last_silver_duckdb_error": str(exc),
                "last_silver_duckdb_error_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        raise


def _write_dlq_batch(
    batch_df: DataFrame,
    batch_id: int,
    kafka_bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    kafka_dlq_topic: str = KAFKA_DLQ_TOPIC,
) -> None:
    """foreachBatch sink for DLQ: parquet + DuckDB + metrics."""
    if batch_df.isEmpty():
        return

    batch_df.write.mode("overwrite").parquet(str(DLQ_DIR / f"batch_id={batch_id}"))

    try:
        import duckdb  # type: ignore

        pdf = batch_df.toPandas()
        with _WAREHOUSE_LOCK:
            con = duckdb.connect(str(WAREHOUSE_PATH))
            try:
                con.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dlq_events (
                        dlq_time TIMESTAMP,
                        dlq_reason VARCHAR,
                        kafka_key VARCHAR,
                        raw_value VARCHAR,
                        topic VARCHAR,
                        partition INTEGER,
                        "offset" BIGINT,
                        kafka_timestamp TIMESTAMP
                    )
                    """
                )
                con.register("dlq_batch", pdf)
                con.execute("BEGIN TRANSACTION")
                try:
                    con.execute(
                        """
                        DELETE FROM dlq_events
                        WHERE EXISTS (
                            SELECT 1 FROM dlq_batch b
                            WHERE dlq_events.topic = b.topic
                              AND dlq_events.partition = b.partition
                              AND dlq_events."offset" = b."offset"
                        )
                        """
                    )
                    con.execute("INSERT INTO dlq_events SELECT * FROM dlq_batch")
                    con.execute("COMMIT")
                except Exception:
                    con.execute("ROLLBACK")
                    raise
                total = con.execute("SELECT COUNT(*) FROM dlq_events").fetchone()[0]
                reasons = (
                    con.execute(
                        "SELECT dlq_reason, COUNT(*) AS n FROM dlq_events "
                        "GROUP BY dlq_reason ORDER BY n DESC"
                    )
                    .fetchdf()
                    .to_dict(orient="records")
                )
            finally:
                con.close()
            _write_metrics(
                {
                    "last_dlq_batch_id": batch_id,
                    "last_dlq_batch_rows": int(len(pdf)),
                    "dlq_rows_total": int(total),
                    "dlq_reasons": reasons,
                    "last_dlq_write_at": datetime.now(timezone.utc).isoformat(),
                }
            )
    except Exception as exc:
        _write_metrics(
            {
                "last_dlq_duckdb_error": str(exc),
                "last_dlq_duckdb_error_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        raise

    producer = _build_dlq_producer(kafka_bootstrap_servers)
    try:
        records = batch_df.toPandas().to_dict(orient="records")
        _publish_dlq_records(records, producer, kafka_dlq_topic)
    except Exception as exc:
        _write_metrics(
            {
                "last_dlq_kafka_error": str(exc),
                "last_dlq_kafka_error_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        raise
    finally:
        producer.close(timeout=10)


def start_stream(
    spark: SparkSession,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    topic: str = KAFKA_TOPIC,
    trigger_interval: str = TRIGGER_INTERVAL,
    once: bool = False,
):
    """Start the structured streaming queries and return them."""
    _ensure_dirs()

    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option(
            "startingOffsets",
            _starting_offsets(once),
        )
        .option("failOnDataLoss", "false")  # resilient to topic recreation in local dev
        .option("maxOffsetsPerTrigger", os.getenv("KAFKA_MAX_OFFSETS_PER_TRIGGER", "10000"))
        .load()
    )

    valid_df, dlq_df = parse_and_validate_raw(raw_kafka, kafka_topic=topic)

    # Bronze: all parsed-valid records as received (before dedupe) - raw/trusted boundary trace
    bronze_query = (
        valid_df.writeStream.outputMode("append")
        .format("parquet")
        .option("path", str(BRONZE_DIR))
        .option("checkpointLocation", str(CHECKPOINT_DIR / "bronze"))
    )
    if once:
        bronze_query = bronze_query.trigger(availableNow=True)
    else:
        bronze_query = bronze_query.trigger(processingTime=trigger_interval)
    bronze_q = bronze_query.start()

    # Silver: deduped + enriched
    silver_df = enrich_silver(dedupe_events(valid_df, watermark_delay=WATERMARK_DELAY))
    silver_writer = (
        silver_df.writeStream.outputMode("append")
        .foreachBatch(_write_silver_batch)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "silver"))
    )
    silver_writer = silver_writer.trigger(availableNow=True) if once else silver_writer.trigger(processingTime=trigger_interval)
    silver_q = silver_writer.start()

    # Gold: windowed aggregates
    gold_df = aggregate_gold(silver_df)
    gold_writer = (
        gold_df.writeStream.outputMode("update")
        .foreachBatch(_upsert_gold_to_duckdb)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "gold"))
    )
    gold_writer = gold_writer.trigger(availableNow=True) if once else gold_writer.trigger(processingTime=trigger_interval)
    gold_q = gold_writer.start()

    # DLQ
    dlq_sink = partial(
        _write_dlq_batch,
        kafka_bootstrap_servers=bootstrap_servers,
        kafka_dlq_topic=KAFKA_DLQ_TOPIC,
    )
    dlq_writer = (
        dlq_df.writeStream.outputMode("append")
        .foreachBatch(dlq_sink)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "dlq"))
    )
    dlq_writer = dlq_writer.trigger(availableNow=True) if once else dlq_writer.trigger(processingTime=trigger_interval)
    dlq_q = dlq_writer.start()

    queries = {"bronze": bronze_q, "silver": silver_q, "gold": gold_q, "dlq": dlq_q}
    _write_metrics(
        {
            "status": "running",
            "mode": "once" if once else "continuous",
            "bootstrap_servers": bootstrap_servers,
            "topic": topic,
            "started_at": datetime.now(timezone.utc).isoformat(),
        }
    )
    return queries


def monitor_lag(spark: SparkSession, queries: Dict[str, Any]) -> None:
    """Log basic progress/lag metrics for active queries."""
    while any(q.isActive for q in queries.values()):
        for name, q in queries.items():
            if not q.isActive:
                failure = q.exception()
                if failure is not None:
                    raise RuntimeError(f"Streaming query '{name}' failed: {failure}")
            progress = q.lastProgress
            if not progress:
                continue
            sources = progress.get("sources", [])
            source_info = []
            for s in sources:
                end_offset = s.get("endOffset")
                latest_offset = s.get("latestOffset")
                source_info.append(
                    {
                        "startOffset": s.get("startOffset"),
                        "endOffset": end_offset,
                        "latestOffset": latest_offset,
                        "estimatedLagRows": _estimate_kafka_lag(
                            end_offset, latest_offset
                        ),
                        "numInputRows": s.get("numInputRows"),
                        "inputRowsPerSecond": s.get("inputRowsPerSecond"),
                        "processedRowsPerSecond": s.get("processedRowsPerSecond"),
                    }
                )
            _write_metrics(
                {
                    f"query_{name}_status": q.status.get("message"),
                    f"query_{name}_recent_progress": {
                        "id": progress.get("id"),
                        "timestamp": progress.get("timestamp"),
                        "numInputRows": progress.get("numInputRows"),
                        "inputRowsPerSecond": progress.get("inputRowsPerSecond"),
                        "processedRowsPerSecond": progress.get("processedRowsPerSecond"),
                        "sources": source_info,
                        "sink": progress.get("sink"),
                    },
                }
            )
        time.sleep(10)


def main() -> None:
    parser = argparse.ArgumentParser(description="Market streaming pipeline (PySpark Structured Streaming)")
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--trigger", default=TRIGGER_INTERVAL)
    parser.add_argument("--once", action="store_true", help="Process available data and stop (batch-like test mode)")
    args = parser.parse_args()

    spark = build_spark()
    print(f"[stream] starting. bootstrap={args.bootstrap_servers} topic={args.topic} once={args.once}")
    queries = start_stream(
        spark,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        trigger_interval=args.trigger,
        once=args.once,
    )

    try:
        if args.once:
            for name, q in queries.items():
                print(f"[stream] awaiting {name}...")
                q.awaitTermination()
            _write_metrics({"status": "completed", "finished_at": datetime.now(timezone.utc).isoformat()})
            print("[stream] all queries completed (once mode).")
        else:
            monitor_lag(spark, queries)
            for q in queries.values():
                q.awaitTermination()
    except KeyboardInterrupt:
        print("[stream] stopping...")
        for q in queries.values():
            if q.isActive:
                q.stop()
        _write_metrics({"status": "stopped", "stopped_at": datetime.now(timezone.utc).isoformat()})
    except Exception as exc:
        _write_metrics(
            {
                "status": "failed",
                "error": str(exc),
                "failed_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
