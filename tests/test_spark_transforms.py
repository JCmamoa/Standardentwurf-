import json
from datetime import datetime, timedelta, timezone

import pytest

pyspark = pytest.importorskip("pyspark")

import duckdb
from pyspark.sql import SparkSession

import src.streaming.stream_job as stream_job
from src.streaming.stream_job import (
    _estimate_kafka_lag,
    _export_gold_snapshot,
    _publish_dlq_records,
    _starting_offsets,
)
from src.streaming.transforms import (
    aggregate_gold,
    dedupe_events,
    enrich_silver,
    parse_and_validate_raw,
)


def test_once_defaults_to_earliest_but_continuous_defaults_to_latest(monkeypatch):
    monkeypatch.delenv("KAFKA_STARTING_OFFSETS", raising=False)
    assert _starting_offsets(once=True) == "earliest"
    assert _starting_offsets(once=False) == "latest"


def test_explicit_starting_offsets_override_mode(monkeypatch):
    monkeypatch.setenv("KAFKA_STARTING_OFFSETS", "latest")
    assert _starting_offsets(once=True) == "latest"


def test_estimated_lag_sums_partition_offset_gaps():
    end = '{"market_ticks":{"0":12,"1":20}}'
    latest = '{"market_ticks":{"0":17,"1":18}}'
    assert _estimate_kafka_lag(end, latest) == 5


def test_publish_dlq_records_checks_delivery_and_uses_kafka_key():
    class FakeFuture:
        def get(self, timeout):
            assert timeout == 10

    class FakeProducer:
        def __init__(self):
            self.sent = []
            self.flushed = False

        def send(self, topic, key, value):
            self.sent.append((topic, key, value))
            return FakeFuture()

        def flush(self, timeout):
            assert timeout == 10
            self.flushed = True

    producer = FakeProducer()
    record = {
        "topic": "market_ticks",
        "partition": 2,
        "offset": 42,
        "dlq_reason": "negative_price",
    }

    _publish_dlq_records([record], producer, "market_ticks_dlq")

    assert producer.sent == [
        ("market_ticks_dlq", "market_ticks:2:42", record)
    ]
    assert producer.flushed is True


def test_write_metrics_rejects_malformed_json(tmp_path, monkeypatch):
    metrics_path = tmp_path / "metrics.json"
    metrics_path.write_text("{bad-json", encoding="utf-8")
    monkeypatch.setattr(stream_job, "METRICS_PATH", metrics_path)

    with pytest.raises(json.JSONDecodeError):
        stream_job._write_metrics({"status": "running"})


def test_gold_parquet_snapshot_replaces_previous_window_values(tmp_path):
    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE TABLE gold_market_1m (window_start TIMESTAMP, symbol VARCHAR, avg_price DOUBLE)"
    )
    con.execute(
        "INSERT INTO gold_market_1m VALUES ('2026-01-01 12:00:00', 'BTC-USD', 100)"
    )
    output_path = tmp_path / "gold_market_1m.parquet"
    _export_gold_snapshot(con, output_path)

    con.execute("DELETE FROM gold_market_1m")
    con.execute(
        "INSERT INTO gold_market_1m VALUES ('2026-01-01 12:00:00', 'BTC-USD', 110)"
    )
    _export_gold_snapshot(con, output_path)

    rows = con.execute(
        "SELECT avg_price FROM read_parquet(?)", [str(output_path)]
    ).fetchall()
    assert rows == [(110.0,)]
    con.close()


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def _raw_df(spark, rows):
    # rows: list of dicts with key/value/topic/partition/offset/timestamp
    return spark.createDataFrame(rows, schema="key string, value string, topic string, partition int, offset long, timestamp timestamp")


def test_parse_and_validate_splits_valid_and_dlq(spark):
    good = {
        "event_id": "e1",
        "symbol": "BTC-USD",
        "price": 100.0,
        "volume": 1.0,
        "currency": "USD",
        "source": "simulator",
        "event_time": datetime.now(timezone.utc).isoformat(),
    }
    bad_missing = {"symbol": "BTC-USD"}  # missing required fields
    bad_negative = {**good, "event_id": "e2", "price": -5}
    bad_type = {**good, "event_id": "e3", "price": "NOT_A_NUMBER"}
    bad_symbol = {**good, "event_id": "e4", "symbol": "XXX-USD"}
    bad_ts = {**good, "event_id": "e5", "event_time": "nope"}
    naive_ts = {
        **good,
        "event_id": "e8",
        "event_time": datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
    }
    bad_nan_price = {**good, "event_id": "e9", "price": float("nan")}
    future = {
        **good,
        "event_id": "e6",
        "event_time": (datetime.now(timezone.utc) + timedelta(minutes=30)).isoformat(),
    }
    too_late = {
        **good,
        "event_id": "e7",
        "event_time": (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat(),
    }

    rows = []
    for i, payload in enumerate(
        [
            good,
            bad_missing,
            bad_negative,
            bad_type,
            bad_symbol,
            bad_ts,
            future,
            too_late,
            naive_ts,
            bad_nan_price,
        ]
    ):
        rows.append(
            {
                "key": payload.get("symbol"),
                "value": json.dumps(payload),
                "topic": "market_ticks",
                "partition": 0,
                "offset": i,
                "timestamp": datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
            }
        )
    # also a totally malformed JSON
    rows.append(
        {
            "key": "BTC-USD",
            "value": "{not-json",
            "topic": "market_ticks",
            "partition": 0,
            "offset": 99,
            "timestamp": datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
        }
    )

    valid_df, dlq_df = parse_and_validate_raw(_raw_df(spark, rows))

    valid = valid_df.collect()
    dlq = dlq_df.collect()

    assert len(valid) == 1
    assert valid[0]["event_id"] == "e1"
    assert valid[0]["symbol"] == "BTC-USD"

    reasons = sorted([r["dlq_reason"] for r in dlq])
    assert "missing_event_id" in reasons
    assert "negative_price" in reasons
    assert "missing_or_invalid_price" in reasons
    assert "invalid_symbol" in reasons
    assert "missing_or_invalid_event_time" in reasons
    assert reasons.count("missing_or_invalid_event_time") >= 2
    assert "future_event_time" in reasons
    assert "event_too_late" in reasons
    # malformed json ends up as malformed_json_or_schema
    assert "malformed_json_or_schema" in reasons


def test_dedupe_events_removes_duplicates_by_event_id(spark):
    data = [
        ("e1", "BTC-USD", 100.0, datetime(2026, 1, 1, 12, 0, 0)),
        ("e1", "BTC-USD", 101.0, datetime(2026, 1, 1, 12, 0, 10)),  # duplicate id
        ("e2", "BTC-USD", 102.0, datetime(2026, 1, 1, 12, 0, 20)),
    ]
    df = spark.createDataFrame(data, schema="event_id string, symbol string, price double, event_time_utc timestamp")
    out = dedupe_events(df, watermark_delay="10 minutes")
    rows = out.collect()
    assert len(rows) == 2
    assert sorted([r["event_id"] for r in rows]) == ["e1", "e2"]


def test_enrich_silver_normalizes_defaults_and_flags_late(spark):
    data = [
        (
            "e1",
            "BTC-USD",
            100.123456789,
            -1.0,
            None,
            None,
            datetime(2026, 1, 1, 12, 0, 0),
            datetime(2026, 1, 1, 12, 10, 0),  # late by 10 min
        ),
        (
            "e2",
            "ETH-USD",
            50.0,
            2.0,
            "USD",
            "simulator",
            datetime(2026, 1, 1, 12, 10, 0),
            datetime(2026, 1, 1, 12, 10, 30),  # on time
        ),
    ]
    df = spark.createDataFrame(
        data,
        schema="event_id string, symbol string, price double, volume double, currency string, source string, event_time_utc timestamp, processing_time timestamp",
    )
    out = enrich_silver(df).collect()
    by_id = {r["event_id"]: r for r in out}

    assert by_id["e1"]["volume"] is None  # negative volume nulled
    assert by_id["e1"]["currency"] == "USD"
    assert by_id["e1"]["source"] == "unknown"
    assert by_id["e1"]["is_late"] is True
    assert by_id["e1"]["price"] == 100.12345679  # rounded

    assert by_id["e2"]["is_late"] is False


def test_aggregate_gold_1m_window(spark):
    data = [
        # window 12:00 for BTC
        ("e2", "BTC-USD", 110.0, 2.0, "USD", "simulator", datetime(2026, 1, 1, 12, 0, 20), datetime(2026, 1, 1, 12, 0, 21), True),
        ("e1", "BTC-USD", 100.0, 1.0, "USD", "simulator", datetime(2026, 1, 1, 12, 0, 10), datetime(2026, 1, 1, 12, 0, 11), False),
        # next window
        ("e3", "BTC-USD", 120.0, 1.0, "USD", "simulator", datetime(2026, 1, 1, 12, 1, 5), datetime(2026, 1, 1, 12, 1, 6), False),
        # other symbol same window
        ("e4", "ETH-USD", 50.0, 5.0, "USD", "simulator", datetime(2026, 1, 1, 12, 0, 30), datetime(2026, 1, 1, 12, 0, 31), False),
    ]
    df = spark.createDataFrame(
        data,
        schema=(
            "event_id string, symbol string, price double, volume double, currency string, source string, "
            "event_time_utc timestamp, processing_time timestamp, is_late boolean"
        ),
    )
    # aggregate_gold expects is_late/volume columns and event_time_utc
    out = aggregate_gold(df).collect()
    # Find BTC 12:00 window
    btc_1200 = [r for r in out if r["symbol"] == "BTC-USD" and str(r["window_start"]).startswith("2026-01-01 12:00")]
    assert len(btc_1200) == 1
    row = btc_1200[0]
    assert row["event_count"] == 2
    assert row["avg_price"] == 105.0
    assert row["min_price"] == 100.0
    assert row["max_price"] == 110.0
    assert row["open_price"] == 100.0
    assert row["close_price"] == 110.0
    assert row["total_volume"] == 3.0
    assert row["late_event_count"] == 1
