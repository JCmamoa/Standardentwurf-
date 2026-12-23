"""
Simple real-time dashboard for the market streaming pipeline.

Reads from the local DuckDB warehouse (populated by the streaming job) and shows:
- latest price per symbol (real-time view)
- 1-minute gold aggregates
- DLQ / data quality metrics
- consumer lag / pipeline health metrics

Run:
  streamlit run src/dashboard/app.py
"""
from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

from src.config import DASHBOARD_REFRESH_SECONDS, METRICS_PATH, WAREHOUSE_PATH

st.set_page_config(page_title="Market Streaming Pipeline", layout="wide")
st.title("Real-Time Streaming Pipeline — Market Ticks")
st.caption("Source: Kafka/Redpanda → PySpark Structured Streaming → DuckDB/Parquet (bronze/silver/gold)")

# Auto-refresh
st_autorefresh = getattr(st, "autorefresh", None)
if st_autorefresh is not None:
    st_autorefresh(interval=DASHBOARD_REFRESH_SECONDS * 1000, key="refresh")
else:
    st.info(f"Auto-refresh is not available in this Streamlit version. Refresh the page manually (about every {DASHBOARD_REFRESH_SECONDS}s).")


def _load_metrics() -> dict:
    if not METRICS_PATH.exists():
        return {}
    try:
        return json.loads(METRICS_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Metrics JSON is invalid: {METRICS_PATH}") from exc
    except OSError as exc:
        raise RuntimeError(f"Could not read metrics: {METRICS_PATH}") from exc


def _query_df(con: duckdb.DuckDBPyConnection, sql: str) -> pd.DataFrame:
    return con.execute(sql).fetchdf()


try:
    metrics = _load_metrics()
except RuntimeError as exc:
    st.error(str(exc))
    st.stop()

# Top-level health
col1, col2, col3, col4, col5 = st.columns(5)
col1.metric("Status", str(metrics.get("status", "no metrics")))
col2.metric("Silver rows", str(metrics.get("silver_rows_total", "-")))
col3.metric("Gold rows", str(metrics.get("gold_rows_total", "-")))
col4.metric("DLQ rows", str(metrics.get("dlq_rows_total", "-")))
col5.metric("Last updated", str(metrics.get("updated_at", "-"))[:19])

if not Path(WAREHOUSE_PATH).exists():
    st.warning(
        "DuckDB warehouse not found yet. Start the pipeline (producer + stream_job) to generate data. "
        f"Expected at: `{WAREHOUSE_PATH}`"
    )
    with st.expander("Raw metrics"):
        st.json(metrics)
    st.stop()

con = duckdb.connect(str(WAREHOUSE_PATH), read_only=True)

# Real-time view: latest price per symbol
st.subheader("Real-Time View (latest price per symbol)")
try:
    latest = _query_df(
        con,
        """
        SELECT symbol, price, volume, source, event_time_utc, processing_time,
               latency_seconds, is_late
        FROM v_latest_price
        ORDER BY symbol
        """,
    )
except duckdb.Error as exc:
    st.error(f"Could not query the latest-price view: {exc}")
    st.stop()
if latest.empty:
    st.info("No Silver data yet. Waiting for the streaming job...")
else:
    st.dataframe(latest, use_container_width=True)

# Gold aggregates
st.subheader("Consolidated History (Gold — one-minute window)")
try:
    gold = _query_df(
        con,
        """
        SELECT window_start, window_end, symbol, event_count, avg_price, min_price,
               max_price, open_price, close_price, total_volume, late_event_count,
               last_processed_at
        FROM gold_market_1m
        ORDER BY window_start DESC, symbol
        LIMIT 200
        """,
    )
except duckdb.Error as exc:
    st.error(f"Could not query Gold aggregates: {exc}")
    st.stop()
if gold.empty:
    st.info("No Gold aggregates yet.")
else:
    # Chart: avg price over time per symbol
    chart_df = gold[["window_start", "symbol", "avg_price"]].copy()
    chart_df = chart_df.sort_values("window_start")
    pivot = chart_df.pivot(index="window_start", columns="symbol", values="avg_price")
    st.line_chart(pivot)
    st.dataframe(gold, use_container_width=True)

# DLQ
st.subheader("Dead-Letter Queue (malformed / invalid messages)")
dlq_reasons = metrics.get("dlq_reasons", [])
if dlq_reasons:
    st.write("Count by reason:")
    st.dataframe(pd.DataFrame(dlq_reasons), use_container_width=True)
else:
    st.write("No DLQ errors have been recorded in metrics yet (or there are no invalid events).")

try:
    dlq_recent = _query_df(
        con,
        """
        SELECT dlq_time, dlq_reason, kafka_key, topic, partition, "offset", raw_value
        FROM dlq_events
        ORDER BY dlq_time DESC
        LIMIT 50
        """,
    )
except duckdb.Error as exc:
    st.error(f"Could not query DLQ events: {exc}")
    st.stop()
if not dlq_recent.empty:
    st.write("Recent DLQ events:")
    st.dataframe(dlq_recent, use_container_width=True)

# Pipeline metrics / lag
st.subheader("Consumption / Lag Metrics")
with st.expander("Raw metrics (JSON)", expanded=False):
    st.json(metrics)

# Per-query progress
query_rows = []
for name in ["bronze", "silver", "gold", "dlq"]:
    prog = metrics.get(f"query_{name}_recent_progress")
    if isinstance(prog, dict):
        row = {
            "query": name,
            "status": metrics.get(f"query_{name}_status"),
            "numInputRows": prog.get("numInputRows"),
            "inputRowsPerSecond": prog.get("inputRowsPerSecond"),
            "processedRowsPerSecond": prog.get("processedRowsPerSecond"),
            "timestamp": prog.get("timestamp"),
        }
        sources = prog.get("sources") or []
        if sources:
            row["estimatedLagRows"] = sources[0].get("estimatedLagRows")
            row["endOffset"] = str(sources[0].get("endOffset"))
            row["latestOffset"] = str(sources[0].get("latestOffset"))
        query_rows.append(row)
if query_rows:
    st.dataframe(pd.DataFrame(query_rows), use_container_width=True)
else:
    st.info("No query progress yet. The stream job reports metrics after the first few micro-batches.")

con.close()
