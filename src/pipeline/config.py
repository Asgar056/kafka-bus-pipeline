"""All settings come from environment variables (see config/pipeline.env)."""

import os
from dataclasses import dataclass
from pathlib import Path

# student ID mod 3 -> (window size, allowed lateness) in seconds
WINDOW_RULES = {0: (30, 10), 1: (60, 30), 2: (120, 60)}


@dataclass(frozen=True)
class WindowConfig:
    size_ms: int
    lateness_ms: int


def window_config_for(student_id: str) -> WindowConfig:
    """Use the number in the ID, so both "2026200688" and "M2026200688" work."""
    digits = "".join(ch for ch in student_id if ch.isascii() and ch.isdigit())
    if not digits:
        raise SystemExit("STUDENT_ID must be set in config/pipeline.env")
    size, lateness = WINDOW_RULES[int(digits) % 3]
    return WindowConfig(size * 1000, lateness * 1000)


@dataclass(frozen=True)
class Settings:
    window: WindowConfig
    seed: int
    bus_count: int
    duration_s: int
    interval_s: int
    late_share: float
    expired_share: float
    malformed_share: float
    malformed_burst: int
    replay_speed: float
    replay_file: Path
    bootstrap: str
    topic: str
    partitions: int
    group: str
    batch_size: int
    crash_after_batches: int


def load_settings() -> Settings:
    env = os.environ.get
    return Settings(
        window=window_config_for(env("STUDENT_ID", "")),
        seed=int(env("SEED", "42")),
        bus_count=int(env("BUS_COUNT", "40")),
        duration_s=int(env("DURATION_SECONDS", "3600")),
        interval_s=int(env("REPORT_INTERVAL_SECONDS", "2")),
        late_share=float(env("LATE_SHARE", "0.08")),
        expired_share=float(env("EXPIRED_SHARE", "0.02")),
        malformed_share=float(env("MALFORMED_SHARE", "0.02")),
        malformed_burst=int(env("MALFORMED_BURST", "100")),
        replay_speed=float(env("REPLAY_SPEED", "60")),
        replay_file=Path(env("REPLAY_FILE", "data/replay.jsonl")),
        bootstrap=env("KAFKA_BOOTSTRAP", "localhost:9092"),
        topic=env("KAFKA_TOPIC", "bus-telemetry"),
        partitions=int(env("KAFKA_PARTITIONS", "6")),
        group=env("KAFKA_GROUP", "window-aggregator"),
        batch_size=int(env("BATCH_SIZE", "1000")),
        crash_after_batches=int(env("CRASH_AFTER_BATCHES", "0")),
    )


def db_conninfo() -> str:
    """Build the connection string; the password is read from a file, never from the repo."""
    from psycopg.conninfo import make_conninfo

    password_file = os.environ.get("DB_PASSWORD_FILE")
    password = Path(password_file).read_text().strip() if password_file else None
    return make_conninfo(
        host=os.environ.get("DB_HOST", "localhost"),
        port=os.environ.get("DB_PORT", "5432"),
        dbname=os.environ.get("DB_NAME", "pipeline"),
        user=os.environ.get("DB_USER", "pipeline"),
        password=password,
        connect_timeout=5,
    )
