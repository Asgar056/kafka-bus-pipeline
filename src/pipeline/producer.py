"""Writes the replay file, then replays it into Kafka at the configured speed."""

import logging
import time

from confluent_kafka import Producer

from pipeline.config import Settings, load_settings
from pipeline.kafka_admin import ensure_topic
from pipeline.replay import build_records, read_replay_file, write_replay_file

log = logging.getLogger("producer")


def replay(s: Settings) -> int:
    failures = []

    def on_delivery(error, _message):
        if error is not None:
            failures.append(str(error))

    producer = Producer(
        {
            "bootstrap.servers": s.bootstrap,
            # Idempotence keeps the order within a partition even when a send is retried.
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
        }
    )
    started, first_arrival, sent = time.monotonic(), None, 0
    for record in read_replay_file(s.replay_file):
        if first_arrival is None:
            first_arrival = record.arrival_ms
        if s.replay_speed > 0:
            due = started + (record.arrival_ms - first_arrival) / 1000 / s.replay_speed
            while (wait := due - time.monotonic()) > 0:
                producer.poll(min(wait, 0.1))
        while True:
            try:
                producer.produce(s.topic, record.payload, record.key, on_delivery=on_delivery)
                break
            except BufferError:  # local queue is full: let the broker catch up
                producer.poll(0.1)
        producer.poll(0)
        sent += 1
        if sent % 10_000 == 0:
            log.info("sent %d events", sent)
        if failures:
            break
    undelivered = producer.flush(60)
    if failures or undelivered:
        raise SystemExit(f"delivery failed: {undelivered} undelivered, errors: {failures[:3]}")
    return sent


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    s = load_settings()
    counts = write_replay_file(build_records(s), s.replay_file)
    log.info("replay file %s written: %s", s.replay_file, dict(counts))
    ensure_topic(s.bootstrap, s.topic, s.partitions)
    log.info("replaying at speed %s (0 = as fast as possible)", s.replay_speed)
    log.info("done, %d events delivered", replay(s))


if __name__ == "__main__":
    main()
