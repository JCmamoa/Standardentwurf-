from src.generator.producer import MarketEventGenerator
from src.streaming.transforms import VALID_SYMBOLS, validate_event_dict


def test_generator_returns_dict():
    gen = MarketEventGenerator(seed=42)
    event = gen.generate()
    assert isinstance(event, dict)


def test_generator_produces_mostly_valid_events():
    gen = MarketEventGenerator(seed=123)
    total = 500
    valid = 0
    reasons = {}
    for _ in range(total):
        event = gen.generate()
        ok, reason = validate_event_dict(event)
        if ok:
            valid += 1
            assert event["symbol"] in VALID_SYMBOLS
            assert event["price"] >= 0
            assert "T" in event["event_time"]
        else:
            reasons[reason] = reasons.get(reason, 0) + 1

    # Generator intentionally injects anomalies; most should still be valid.
    assert valid >= int(total * 0.65)
    # And we should see some invalids (resilience demo)
    assert sum(reasons.values()) >= 20
    assert set(reasons.keys()).issubset(
        {
            "malformed_json_or_schema",
            "missing_event_id",
            "missing_symbol",
            "invalid_symbol",
            "missing_or_invalid_price",
            "negative_price",
            "price_out_of_range",
            "missing_or_invalid_event_time",
            "future_event_time",
            "event_too_late",
        }
    )


def test_generator_can_emit_duplicate_event_id():
    # Force duplicate by calling generate twice and checking the internal behavior:
    # We simulate by generating many events and looking for repeated event_ids.
    gen = MarketEventGenerator(seed=7)
    ids = [gen.generate().get("event_id") for _ in range(400)]
    # filter out non-string/None from malformed cases
    str_ids = [i for i in ids if isinstance(i, str)]
    assert len(str_ids) != len(set(str_ids))


def test_generator_emits_out_of_order_or_timezone_cases():
    gen = MarketEventGenerator(seed=99)
    events = [gen.generate() for _ in range(300)]
    # look for non-UTC offset timestamps (+00:00 is UTC; others indicate drift)
    has_offset = False
    for e in events:
        ts = e.get("event_time")
        if isinstance(ts, str) and ("+00:00" not in ts and not ts.endswith("Z")):
            # has some explicit offset like -03:00 or +09:00
            if any(ts.endswith(suf) for suf in ["-03:00", "-05:00", "+01:00", "+02:00", "+09:00"]):
                has_offset = True
                break
    assert has_offset
