"""Fault injection: turns the clean stream into a messy but reproducible one.

Each event gets an arrival time. A late event keeps its event time but arrives after newer events
of the same bus. An "expired" event is delayed so much that its window is already closed.
A malformed event keeps its place in the stream but its payload is broken.
"""

import json
import random
from dataclasses import dataclass

from pipeline.config import WindowConfig
from pipeline.simulator import SimEvent, iso_ms


@dataclass(frozen=True)
class ReplayRecord:
    arrival_ms: int
    key: str
    payload: str  # exactly what is sent to Kafka
    fault: str | None  # label for reporting only; never sent to Kafka


def encode(event: SimEvent) -> dict:
    return {
        "event_id": event.event_id,
        "event_time": iso_ms(event.event_ms),
        "bus_id": event.bus_id,
        "speed_kmh": event.speed_kmh,
    }


def corrupt(event: SimEvent, rng: random.Random) -> str:
    good = encode(event)
    text = json.dumps(good)
    kind = rng.randrange(7)
    if kind == 0:
        return text[: rng.randrange(5, len(text) - 1)]  # truncated JSON
    if kind == 1:
        return f"###{rng.getrandbits(64):016x}###"  # not JSON at all
    if kind == 2:
        del good[rng.choice(["event_id", "event_time", "bus_id", "speed_kmh"])]
    elif kind == 3:
        good["event_time"] = "yesterday"
    elif kind == 4:
        good["event_time"] = "2099" + good["event_time"][4:]  # broken clock
    elif kind == 5:
        good["speed_kmh"] = "fast"
    else:
        good["speed_kmh"] = rng.choice([-1, 1]) * rng.randint(500, 9999)
    return json.dumps(good)


def inject_faults(
    events: list[SimEvent],
    window: WindowConfig,
    interval_s: int,
    seed: int,
    late_share: float,
    expired_share: float,
    malformed_share: float,
    malformed_burst: int,
) -> list[ReplayRecord]:
    """late_share includes expired_share; the rest of the late events stay within the allowance."""
    if not 0 <= expired_share <= late_share or late_share + malformed_share > 0.5:
        raise ValueError("need 0 <= expired_share <= late_share and at most 50% faults in total")
    min_late_ms = 3 * interval_s * 1000
    if min_late_ms > window.lateness_ms:
        raise ValueError("report interval is too long for the allowed lateness")

    rng = random.Random(f"faults-{seed}")
    total = len(events)
    n_expired = round(total * expired_share)
    n_late = round(total * late_share) - n_expired
    n_malformed = round(total * malformed_share)
    burst = min(malformed_burst, n_malformed)

    malformed: set[int] = set()
    if burst:
        start = rng.randrange(total - burst + 1)
        malformed.update(range(start, start + burst))
    free = [i for i in range(total) if i not in malformed]
    malformed.update(rng.sample(free, n_malformed - burst))

    # A window can only be expired while newer events still follow, so leave room at the end.
    expired_min_ms = window.size_ms + window.lateness_ms + 15_000
    expired_max_ms = expired_min_ms + 60_000
    last_ms = events[-1].event_ms if events else 0
    free = [i for i in range(total) if i not in malformed]
    can_expire = [i for i in free if events[i].event_ms + expired_max_ms < last_ms]
    expired = set(rng.sample(can_expire, n_expired))
    can_be_late = [
        i for i in free if i not in expired and events[i].event_ms + window.lateness_ms < last_ms
    ]
    late = set(rng.sample(can_be_late, n_late))

    records = []
    for i, event in enumerate(events):
        payload, fault, delay = json.dumps(encode(event)), None, 0
        if i in malformed:
            payload, fault = corrupt(event, rng), "malformed"
        elif i in expired:
            fault, delay = "expired", rng.randint(expired_min_ms, expired_max_ms)
        elif i in late:
            fault, delay = "late", rng.randint(min_late_ms, window.lateness_ms)
        records.append(ReplayRecord(event.event_ms + delay, event.bus_id, payload, fault))
    records.sort(key=lambda r: r.arrival_ms)  # stable, so equal arrivals stay deterministic
    return records
