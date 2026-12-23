"""Measure consumer throughput.

The replay is loaded into a temporary topic first, so the producer does not limit the result.
Then one consumer drains it into a temporary database. The real results are not touched.
"""

import logging
import time
from dataclasses import replace
from pathlib import Path

import psycopg
from confluent_kafka.admin import AdminClient
from psycopg.conninfo import make_conninfo

from pipeline.config import db_conninfo, load_settings
from pipeline.consumer import PipelineConsumer
from pipeline.kafka_admin import ensure_topic
from pipeline.migrate import migrate
from pipeline.producer import replay
from pipeline.replay import build_records, write_replay_file


def run_once(settings, conninfo: str) -> tuple[float, int, dict]:
    """Return (seconds from first batch to last commit, messages, seconds per stage)."""
    consumer = PipelineConsumer(settings, conninfo)
    marks = []
    process = consumer.process

    def timed(messages):
        marks.append(time.perf_counter())
        process(messages)
        marks.append(time.perf_counter())

    consumer.process = timed
    consumer.run(idle_exit_s=5)
    return marks[-1] - marks[0], consumer.totals["messages"], dict(consumer.seconds)


def main() -> None:
    logging.basicConfig(level=logging.WARNING)
    base = load_settings()
    run_id = f"bench_{int(time.time())}"
    source = replace(base, topic=run_id, replay_speed=0, replay_file=Path(f"/tmp/{run_id}.jsonl"))
    admin_conninfo = db_conninfo()
    write_replay_file(build_records(source), source.replay_file)
    ensure_topic(source.bootstrap, source.topic, source.partitions)
    t0 = time.perf_counter()
    sent = replay(source)
    print(f"producer: {sent} events, {sent / (time.perf_counter() - t0):,.0f} events/s")
    print(f"{'batch size':>10}{'events/s':>12}{'validate':>10}{'database':>10}{'offsets':>10}")
    try:
        for batch_size in (1, 100, 1000, 5000):
            name = f"{run_id}_{batch_size}"
            with psycopg.connect(admin_conninfo, autocommit=True) as conn:
                conn.execute(f'CREATE DATABASE "{name}"')
            try:
                conninfo = make_conninfo(admin_conninfo, dbname=name)
                migrate(conninfo, Path("migrations"))
                settings = replace(source, group=name, batch_size=batch_size)
                seconds, messages, stages = run_once(settings, conninfo)
                if messages != sent:
                    raise SystemExit(f"consumed {messages} of {sent} events")
                share = [stages[k] / seconds for k in ("validate", "database", "offset_commit")]
                print(
                    f"{batch_size:>10}{messages / seconds:>12,.0f}"
                    + "".join(f"{value:>10.0%}" for value in share)
                )
            finally:
                with psycopg.connect(admin_conninfo, autocommit=True) as conn:
                    conn.execute(f'DROP DATABASE "{name}"')
    finally:
        source.replay_file.unlink()
        # Keep a reference to the client until the deletion is confirmed,
        # otherwise it is destroyed first and the future fails with _DESTROY.
        admin = AdminClient({"bootstrap.servers": source.bootstrap})
        admin.delete_topics([run_id])[run_id].result(timeout=30)


if __name__ == "__main__":
    main()
