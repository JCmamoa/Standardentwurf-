from datetime import datetime, timezone

import pytest

from src.streaming.transforms import normalize_event_dict, validate_event_dict


def base_event():
    return {
        "event_id": "evt-1",
        "symbol": "BTC-USD",
        "price": 100.0,
        "volume": 1.5,
        "currency": "USD",
        "source": "simulator",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "ingested_at": None,
    }


def test_validate_valid_event():
    ok, reason = validate_event_dict(base_event())
    assert ok is True
    assert reason is None


@pytest.mark.parametrize(
    "mutation,expected_reason",
    [
        ({"event_id": None}, "missing_event_id"),
        ({"event_id": ""}, "missing_event_id"),
        ({"symbol": None}, "missing_symbol"),
        ({"symbol": "UNKNOWN-USD"}, "invalid_symbol"),
        ({"price": None}, "missing_or_invalid_price"),
        ({"price": "100"}, "missing_or_invalid_price"),
        ({"price": float("nan")}, "missing_or_invalid_price"),
        ({"price": float("inf")}, "missing_or_invalid_price"),
        ({"price": -1}, "negative_price"),
        ({"price": 1_000_001}, "price_out_of_range"),
        ({"event_time": None}, "missing_or_invalid_event_time"),
        ({"event_time": "not-a-timestamp"}, "missing_or_invalid_event_time"),
        ({"event_time": "2026-01-01T12:00:00"}, "missing_or_invalid_event_time"),  # naive tz ambiguous
    ],
)
def test_validate_invalid_events(mutation, expected_reason):
    event = base_event()
    event.update(mutation)
    ok, reason = validate_event_dict(event)
    assert ok is False
    assert reason == expected_reason


def test_normalize_event_timezone_to_utc():
    event = base_event()
    event["event_time"] = "2026-01-01T09:00:00-03:00"  # same instant as 12:00:00Z
    out = normalize_event_dict(event)
    assert out["event_time_utc"].startswith("2026-01-01T12:00:00+00:00")
    assert out["price"] == 100.0
    assert out["currency"] == "USD"


def test_normalize_defaults_and_negative_volume():
    event = base_event()
    event["volume"] = -5
    event["currency"] = None
    event["source"] = None
    out = normalize_event_dict(event)
    assert out["volume"] is None
    assert out["currency"] == "USD"
    assert out["source"] == "unknown"


@pytest.mark.parametrize("volume", [float("nan"), float("inf"), "not-a-number"])
def test_normalize_non_finite_or_invalid_volume_to_null(volume):
    event = base_event()
    event["volume"] = volume
    assert normalize_event_dict(event)["volume"] is None


@pytest.mark.parametrize(
    "offset_minutes,expected_reason",
    [
        (30, "future_event_time"),
        (-11, "event_too_late"),
    ],
)
def test_validate_rejects_timestamps_outside_supported_window(
    offset_minutes, expected_reason
):
    from datetime import timedelta

    event = base_event()
    event["event_time"] = (
        datetime.now(timezone.utc) + timedelta(minutes=offset_minutes)
    ).isoformat()
    ok, reason = validate_event_dict(event)
    assert ok is False
    assert reason == expected_reason
