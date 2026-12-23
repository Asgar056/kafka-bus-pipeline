"""Kafka consumer: validate, aggregate, write to PostgreSQL, and only then commit offsets."""

import logging
import os
import signal
import time
from collections import Counter
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, KafkaException, Message, TopicPartition

from pipeline.config import Settings, db_conninfo, load_settings
from pipeline.kafka_admin import ensure_topic
from pipeline.sink import BatchResult, DeadLetter, check_settings, write_batch
from pipeline.validation import Event, InvalidEvent, parse_event

log = logging.getLogger("consumer")
HEARTBEAT = Path(os.environ.get("HEARTBEAT_FILE", "/tmp/consumer-heartbeat"))
DB_RETRY_SECONDS = 120


def validate_messages(messages: list[Message]) -> tuple[list[Event], list[DeadLetter]]:
    events, dead = [], []
    now_ms = int(time.time() * 1000)
    for m in messages:
        try:
            events.append(parse_event(m.value(), now_ms))
        except InvalidEvent as exc:
            dead.append(
                DeadLetter(
                    m.topic(),
                    m.partition(),
                    m.offset(),
                    max(m.timestamp()[1], 0),
                    m.key(),
                    m.value(),
                    exc.reason,
                    exc.detail,
                )
            )
    return events, dead


def next_offsets(messages: list[Message]) -> list[TopicPartition]:
    """Kafka expects the offset of the next message to read, so last processed + 1."""
    last = {(m.topic(), m.partition()): m.offset() for m in messages}
    return [TopicPartition(topic, part, offset + 1) for (topic, part), offset in last.items()]


class PipelineConsumer:
    def __init__(self, settings: Settings, conninfo: str):
        self.settings = settings
        self.conninfo = conninfo
        self.conn: psycopg.Connection | None = None
        self.running = True
        self.totals: Counter = Counter()
        self.seconds: Counter = Counter()
        self.batches = 0
        self.consumer = Consumer(
            {
                "bootstrap.servers": settings.bootstrap,
                "group.id": settings.group,
                "auto.offset.reset": "earliest",
                # A killed consumer is replaced after 10 s instead of the default 45 s.
                "session.timeout.ms": 10_000,
                # Offsets are committed by hand in process(), after the database commit.
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
            }
        )

    def stop(self, *_args) -> None:
        self.running = False

    def connect(self) -> psycopg.Connection:
        if self.conn is None or self.conn.closed:
            self.conn = psycopg.connect(self.conninfo, autocommit=True)
            check_settings(self.conn, self.settings.window)
        return self.conn

    def write_with_retry(self, events: list[Event], dead: list[DeadLetter]) -> BatchResult:
        """Retry the same batch while PostgreSQL is unavailable; nothing is skipped."""
        deadline, delay = time.monotonic() + DB_RETRY_SECONDS, 1
        while True:
            try:
                return write_batch(self.connect(), self.settings.window, events, dead)
            except psycopg.OperationalError as exc:
                if self.conn is not None:
                    self.conn.close()
                if time.monotonic() > deadline or not self.running:
                    raise
                log.warning("database unavailable, retrying in %ds: %s", delay, exc)
                HEARTBEAT.touch()
                time.sleep(delay)
                delay = min(delay * 2, 10)

    def process(self, messages: list[Message]) -> None:
        t0 = time.perf_counter()
        events, dead = validate_messages(messages)
        t1 = time.perf_counter()
        result = self.write_with_retry(events, dead)
        t2 = time.perf_counter()
        self.batches += 1
        if self.batches == self.settings.crash_after_batches:
            log.error("simulated crash: database committed, offsets not committed")
            os._exit(137)
        try:
            self.consumer.commit(offsets=next_offsets(messages), asynchronous=False)
        except KafkaException as exc:
            # The rows are stored. The messages will be redelivered and skipped as duplicates.
            log.warning("offset commit failed: %s", exc)
        t3 = time.perf_counter()
        self.totals.update(messages=len(messages), **vars(result))
        self.seconds.update(validate=t1 - t0, database=t2 - t1, offset_commit=t3 - t2)

    def run(self, idle_exit_s: float | None = None) -> None:
        self.connect()
        self.consumer.subscribe([self.settings.topic])
        last_message = last_log = time.monotonic()
        logged = 0
        try:
            while self.running:
                polled = self.consumer.consume(self.settings.batch_size, timeout=0.5)
                HEARTBEAT.touch()
                messages = []
                for m in polled:
                    if m.error():
                        if m.error().fatal():
                            raise KafkaException(m.error())
                        log.warning("kafka: %s", m.error())
                    else:
                        messages.append(m)
                now = time.monotonic()
                if messages:
                    self.process(messages)
                    last_message = now
                elif idle_exit_s is not None and now - last_message > idle_exit_s:
                    break
                if now - last_log >= 5 and self.totals["messages"] != logged:
                    log.info("totals %s", dict(self.totals))
                    last_log, logged = now, self.totals["messages"]
        finally:
            log.info("stopping, totals %s", dict(self.totals))
            self.consumer.close()
            if self.conn is not None:
                self.conn.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    settings = load_settings()
    log.info("window %d ms, lateness %d ms", settings.window.size_ms, settings.window.lateness_ms)
    ensure_topic(settings.bootstrap, settings.topic, settings.partitions)
    consumer = PipelineConsumer(settings, db_conninfo())
    signal.signal(signal.SIGTERM, consumer.stop)
    signal.signal(signal.SIGINT, consumer.stop)
    consumer.run()


if __name__ == "__main__":
    main()
