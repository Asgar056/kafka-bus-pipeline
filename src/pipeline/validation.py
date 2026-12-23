"""Validation of raw Kafka messages. No Kafka or database imports, so it is easy to unit test."""

import json
import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation

ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,64}")
TIME_PATTERN = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?(Z|[+-]\d\d:\d\d)")
REQUIRED = ("event_id", "event_time", "bus_id", "speed_kmh")
MIN_SPEED, MAX_SPEED = Decimal(0), Decimal(150)
MAX_CLOCK_SKEW_MS = 5 * 60 * 1000


@dataclass(frozen=True)
class Event:
    event_id: str
    entity_id: str
    event_ms: int
    value: Decimal


class InvalidEvent(Exception):
    def __init__(self, reason: str, detail: str):
        super().__init__(f"{reason}: {detail}")
        self.reason = reason
        self.detail = detail


def _reject_constant(name: str):
    raise ValueError(f"{name} is not valid JSON")


def parse_event(raw: bytes | None, now_ms: int) -> Event:
    """Return a valid Event or raise InvalidEvent with a reason code."""
    if raw is None:
        raise InvalidEvent("empty_message", "message has no value")
    try:
        data = json.loads(
            raw.decode("utf-8"),
            parse_float=Decimal,
            parse_int=Decimal,
            parse_constant=_reject_constant,
        )
    except (ValueError, RecursionError, InvalidOperation) as exc:
        raise InvalidEvent("invalid_json", type(exc).__name__) from exc
    if not isinstance(data, dict):
        raise InvalidEvent("not_an_object", type(data).__name__)

    missing = [name for name in REQUIRED if data.get(name) is None]
    if missing:
        raise InvalidEvent("missing_field", ", ".join(missing))

    for name in ("event_id", "bus_id"):
        if not isinstance(data[name], str) or not ID_PATTERN.fullmatch(data[name]):
            raise InvalidEvent("invalid_identifier", name)

    event_time = data["event_time"]
    try:
        if not isinstance(event_time, str) or not TIME_PATTERN.fullmatch(event_time):
            raise ValueError
        moment = datetime.fromisoformat(event_time)
        event_ms = int(moment.timestamp()) * 1000 + moment.microsecond // 1000
    except (ValueError, OverflowError) as exc:
        raise InvalidEvent("invalid_timestamp", "expected ISO 8601 with a time zone") from exc
    if event_ms < 0:
        raise InvalidEvent("invalid_timestamp", "before 1970")
    # A clock far in the future would push the watermark forward and close every window.
    if event_ms > now_ms + MAX_CLOCK_SKEW_MS:
        raise InvalidEvent("timestamp_in_future", event_time)

    speed = data["speed_kmh"]
    if not isinstance(speed, Decimal):
        raise InvalidEvent("value_not_numeric", type(speed).__name__)
    if not MIN_SPEED <= speed <= MAX_SPEED:
        raise InvalidEvent("value_out_of_range", f"allowed {MIN_SPEED}..{MAX_SPEED} km/h")

    # Three decimals are far below sensor precision and keep stored numbers small.
    return Event(data["event_id"], data["bus_id"], event_ms, round(speed, 3))
