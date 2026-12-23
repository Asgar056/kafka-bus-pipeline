"""Event source: simulated GPS telemetry of a city bus fleet.

Every bus reports its speed at a fixed interval. The output depends only on the arguments.
"""

import random
from dataclasses import dataclass
from datetime import UTC, datetime

START_MS = int(datetime(2026, 12, 1, 6, 0, tzinfo=UTC).timestamp() * 1000)


@dataclass(frozen=True)
class SimEvent:
    event_id: str
    bus_id: str
    event_ms: int
    speed_kmh: float


def iso_ms(ms: int) -> str:
    stamp = datetime.fromtimestamp(ms // 1000, UTC).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{stamp}.{ms % 1000:03d}Z"


def simulate(seed: int, buses: int, duration_s: int, interval_s: int) -> list[SimEvent]:
    """Return the clean events of the whole fleet, sorted by event time."""
    rng = random.Random(f"fleet-{seed}")
    events = []
    for number in range(1, buses + 1):
        bus_id = f"bus-{number:03d}"
        phase_ms = rng.randrange(interval_s * 1000)
        speed = rng.uniform(10, 50)
        stopped = 0
        for i in range(duration_s // interval_s):
            if stopped:
                stopped -= 1
                reading = 0.0
            else:
                speed = min(75.0, max(5.0, speed + rng.uniform(-6, 6)))
                reading = round(speed, 1)
                if rng.random() < 0.02:  # the bus reaches a stop
                    stopped = rng.randint(5, 15)
            event_ms = START_MS + phase_ms + i * interval_s * 1000
            events.append(SimEvent(f"{bus_id}-s{seed}-{i:06d}", bus_id, event_ms, reading))
    events.sort(key=lambda e: (e.event_ms, e.bus_id))
    return events
