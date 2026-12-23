"""PostgreSQL sink. One Kafka batch is one database transaction, and repeating it is harmless."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import psycopg

from pipeline.config import WindowConfig
from pipeline.validation import Event
from pipeline.windowing import TumblingWindows, WindowState, window_start

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def to_time(ms: int) -> datetime:
    return EPOCH + timedelta(milliseconds=ms)


def to_ms(moment: datetime) -> int:
    return (moment - EPOCH) // timedelta(milliseconds=1)


@dataclass(frozen=True)
class DeadLetter:
    topic: str
    partition: int
    offset: int
    timestamp_ms: int
    key: bytes | None
    payload: bytes | None
    reason: str
    detail: str


@dataclass(frozen=True)
class BatchResult:
    applied: int
    late: int
    duplicates: int
    dead: int


def check_settings(conn: psycopg.Connection, config: WindowConfig) -> None:
    """Refuse to mix windows of different sizes in one table."""
    wanted = (config.size_ms, config.lateness_ms)
    with conn.transaction():
        conn.execute(
            "INSERT INTO pipeline_settings (window_size_ms, lateness_ms) VALUES (%s, %s)"
            " ON CONFLICT DO NOTHING",
            wanted,
        )
        stored = conn.execute(
            "SELECT window_size_ms, lateness_ms FROM pipeline_settings"
        ).fetchone()
    if stored != wanted:
        raise SystemExit(
            f"database was built with (window, lateness) = {stored} ms, now configured {wanted} ms;"
            " run 'docker compose down -v' first"
        )


def write_batch(
    conn: psycopg.Connection,
    config: WindowConfig,
    events: Sequence[Event],
    dead_letters: Sequence[DeadLetter],
) -> BatchResult:
    """Apply one batch atomically. On return the transaction is committed."""
    with conn.transaction():
        _insert_dead_letters(conn, dead_letters)
        fresh, late = [], []
        if events:
            windows = TumblingWindows(config, max_event_ms=_lock_progress(conn, events))
            fresh = _claim_new_events(conn, events)
            windows.windows = _load_windows(conn, config, fresh)
            late = windows.add_all(fresh)
            _upsert_windows(conn, config, windows.windows)
            _insert_late_events(conn, config, late)
            _save_progress(conn, windows.max_event_ms)
    return BatchResult(
        applied=len(fresh) - len(late),
        late=len(late),
        duplicates=len(events) - len(fresh),
        dead=len(dead_letters),
    )


def _lock_progress(conn: psycopg.Connection, events: Sequence[Event]) -> dict[str, int]:
    """Read the watermark state and lock it, so two consumers never update one bus at once."""
    entities = sorted({event.entity_id for event in events})
    conn.execute(
        "INSERT INTO entity_progress (entity_id) SELECT unnest(%s::text[]) ON CONFLICT DO NOTHING",
        (entities,),
    )
    rows = conn.execute(
        "SELECT entity_id, max_event_time FROM entity_progress"
        " WHERE entity_id = ANY(%s) ORDER BY entity_id FOR UPDATE",
        (entities,),
    )
    return {entity: to_ms(newest) for entity, newest in rows if newest is not None}


def _claim_new_events(conn: psycopg.Connection, events: Sequence[Event]) -> list[Event]:
    """Keep only events that were never applied before. This line makes redelivery safe."""
    unique = {event.event_id: event for event in reversed(events)}  # first occurrence wins
    rows = conn.execute(
        "INSERT INTO processed_events (event_id) SELECT unnest(%s::text[])"
        " ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
        (sorted(unique),),
    )
    new_ids = {row[0] for row in rows}
    return [e for e in events if e.event_id in new_ids and unique[e.event_id] is e]


def _load_windows(
    conn: psycopg.Connection, config: WindowConfig, events: Sequence[Event]
) -> dict[tuple[str, int], WindowState]:
    keys = sorted({(e.entity_id, window_start(e.event_ms, config.size_ms)) for e in events})
    rows = conn.execute(
        "SELECT entity_id, window_start, event_count, value_sum FROM window_results"
        " JOIN unnest(%s::text[], %s::timestamptz[]) AS k (entity_id, window_start)"
        " USING (entity_id, window_start)",
        ([k[0] for k in keys], [to_time(k[1]) for k in keys]),
    )
    return {(e, to_ms(start)): WindowState(count, total) for e, start, count, total in rows}


def _upsert_windows(
    conn: psycopg.Connection, config: WindowConfig, windows: dict[tuple[str, int], WindowState]
) -> None:
    items = sorted(windows.items(), key=lambda item: item[0])
    conn.execute(
        "INSERT INTO window_results (entity_id, window_start, window_end, event_count, value_sum)"
        " SELECT * FROM unnest(%s::text[], %s::timestamptz[], %s::timestamptz[],"
        " %s::integer[], %s::numeric[])"
        " ON CONFLICT (entity_id, window_start) DO UPDATE"
        " SET event_count = EXCLUDED.event_count, value_sum = EXCLUDED.value_sum",
        (
            [key[0] for key, _ in items],
            [to_time(key[1]) for key, _ in items],
            [to_time(key[1] + config.size_ms) for key, _ in items],
            [state.count for _, state in items],
            [state.total for _, state in items],
        ),
    )


def _insert_late_events(conn: psycopg.Connection, config: WindowConfig, late: list) -> None:
    if not late:
        return
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO late_events (event_id, entity_id, event_time, value,"
            " window_start, window_end, watermark) VALUES (%s, %s, %s, %s, %s, %s, %s)",
            [
                (
                    item.event.event_id,
                    item.event.entity_id,
                    to_time(item.event.event_ms),
                    item.event.value,
                    to_time(item.window_start_ms),
                    to_time(item.window_start_ms + config.size_ms),
                    to_time(item.watermark_ms),
                )
                for item in late
            ],
        )


def _save_progress(conn: psycopg.Connection, max_event_ms: dict[str, int]) -> None:
    conn.execute(
        "UPDATE entity_progress p SET max_event_time = v.newest"
        " FROM unnest(%s::text[], %s::timestamptz[]) AS v (entity_id, newest)"
        " WHERE p.entity_id = v.entity_id AND p.max_event_time IS DISTINCT FROM v.newest",
        (list(max_event_ms), [to_time(ms) for ms in max_event_ms.values()]),
    )


def _insert_dead_letters(conn: psycopg.Connection, dead_letters: Sequence[DeadLetter]) -> None:
    if not dead_letters:
        return
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO dead_letters (topic, kafka_partition, kafka_offset, kafka_timestamp,"
            " message_key, payload, reason, detail) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
            " ON CONFLICT DO NOTHING",
            [
                (
                    d.topic,
                    d.partition,
                    d.offset,
                    to_time(d.timestamp_ms),
                    d.key,
                    d.payload,
                    d.reason,
                    d.detail,
                )
                for d in dead_letters
            ],
        )
