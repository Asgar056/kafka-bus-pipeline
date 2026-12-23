"""Tumbling windows and lateness rules. Pure Python: no Kafka, no database, no clock."""

from collections.abc import Iterable
from dataclasses import dataclass, field
from decimal import Decimal

from pipeline.config import WindowConfig
from pipeline.validation import Event

WindowKey = tuple[str, int]  # (entity_id, window start in ms)


def window_start(event_ms: int, size_ms: int) -> int:
    return event_ms - event_ms % size_ms


@dataclass
class WindowState:
    count: int = 0
    total: Decimal = Decimal(0)


@dataclass(frozen=True)
class LateEvent:
    event: Event
    window_start_ms: int
    watermark_ms: int


@dataclass
class TumblingWindows:
    """Applies events in arrival order.

    `max_event_ms` and `windows` are the state from earlier batches; both are updated in place.
    The watermark is kept per entity, so results depend only on the order of events within one
    entity. Kafka guarantees exactly that order when the entity is the message key.
    """

    config: WindowConfig
    max_event_ms: dict[str, int] = field(default_factory=dict)
    windows: dict[WindowKey, WindowState] = field(default_factory=dict)

    def watermark(self, entity_id: str) -> int | None:
        newest = self.max_event_ms.get(entity_id)
        return None if newest is None else newest - self.config.lateness_ms

    def is_closed(self, entity_id: str, start_ms: int) -> bool:
        watermark = self.watermark(entity_id)
        return watermark is not None and start_ms + self.config.size_ms <= watermark

    def add(self, event: Event) -> LateEvent | None:
        """Add the event to its window, or return it as late if that window is closed."""
        start = window_start(event.event_ms, self.config.size_ms)
        if self.is_closed(event.entity_id, start):
            return LateEvent(event, start, self.watermark(event.entity_id))
        state = self.windows.setdefault((event.entity_id, start), WindowState())
        state.count += 1
        state.total += event.value
        newest = self.max_event_ms.get(event.entity_id, event.event_ms)
        self.max_event_ms[event.entity_id] = max(newest, event.event_ms)
        return None

    def add_all(self, events: Iterable[Event]) -> list[LateEvent]:
        return [late for event in events if (late := self.add(event)) is not None]
