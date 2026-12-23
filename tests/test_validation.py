import json
from decimal import Decimal

import pytest

from pipeline.validation import InvalidEvent, parse_event

NOW_MS = 1_800_000_000_000
GOOD = {
    "event_id": "bus-001-s42-000001",
    "event_time": "2026-12-01T06:00:00.250Z",
    "bus_id": "bus-001",
    "speed_kmh": 31.4,
}


def reason(raw) -> str:
    with pytest.raises(InvalidEvent) as caught:
        parse_event(raw, NOW_MS)
    return caught.value.reason


def changed(**fields) -> bytes:
    return json.dumps(GOOD | fields).encode()


def test_valid_event():
    event = parse_event(json.dumps(GOOD).encode(), NOW_MS)
    assert event.event_ms == 1_796_104_800_250
    assert event.value == Decimal("31.4")


def test_time_zone_offset_is_converted_to_utc():
    a = parse_event(changed(event_time="2026-12-01T10:00:00+04:00"), NOW_MS)
    b = parse_event(changed(event_time="2026-12-01T06:00:00Z"), NOW_MS)
    assert a.event_ms == b.event_ms


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, "empty_message"),
        (b"", "invalid_json"),
        (b"\xff\xfe", "invalid_json"),
        (b'{"event_id": "x', "invalid_json"),
        (b"[" * 200_000, "invalid_json"),
        (b'{"speed_kmh": NaN}', "invalid_json"),
        (b"[1, 2]", "not_an_object"),
        (b"{}", "missing_field"),
        (changed(bus_id=None), "missing_field"),
        (changed(bus_id=""), "invalid_identifier"),
        (changed(event_id="a\u0000b"), "invalid_identifier"),
        (changed(event_id=5), "invalid_identifier"),
        (changed(event_time="yesterday"), "invalid_timestamp"),
        (changed(event_time="2026-12-01T06:00:00"), "invalid_timestamp"),
        (changed(event_time="2026-13-01T06:00:00Z"), "invalid_timestamp"),
        (changed(event_time="0001-01-01T00:00:00+10:00"), "invalid_timestamp"),
        (changed(event_time=1_796_104_800), "invalid_timestamp"),
        (changed(event_time="2099-12-01T06:00:00Z"), "timestamp_in_future"),
        (changed(speed_kmh="fast"), "value_not_numeric"),
        (changed(speed_kmh=True), "value_not_numeric"),
        (changed(speed_kmh=-1), "value_out_of_range"),
        (changed(speed_kmh=150.1), "value_out_of_range"),
        (changed(speed_kmh=0).replace(b": 0}", b": 1e999999}"), "value_out_of_range"),
    ],
)
def test_invalid_messages_get_a_reason(raw, expected):
    assert reason(raw) == expected
