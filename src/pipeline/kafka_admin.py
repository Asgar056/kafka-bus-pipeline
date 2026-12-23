"""Topic creation, shared by the producer and the consumer."""

import logging

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

log = logging.getLogger(__name__)


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    future = admin.create_topics([NewTopic(topic, partitions, replication_factor=1)])[topic]
    try:
        future.result(timeout=30)
        log.info("created topic %s with %d partitions", topic, partitions)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
        actual = len(admin.list_topics(topic, timeout=30).topics[topic].partitions)
        if actual != partitions:
            # A different count would move buses between partitions and break their order.
            raise SystemExit(
                f"topic {topic} has {actual} partitions, expected {partitions}"
            ) from exc
