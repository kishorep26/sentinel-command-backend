"""The topics the pipeline uses, and creating them."""

from typing import Any

from loguru import logger

from app.core.config import settings

PARTITIONS = 3  # events are keyed by incident id, so one incident stays in one partition


def client(**specific: Any) -> dict[str, Any]:
    """librdkafka settings for a producer, consumer or admin client of this deployment."""
    if not settings.kafka_bootstrap_servers:
        raise SystemExit("KAFKA_BOOTSTRAP_SERVERS is not set")
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        **settings.kafka_client_config,
        **specific,
    }


def dead_letter(topic: str) -> str:
    return f"{topic}.dlq"


def ensure(topic: str, partitions: int = PARTITIONS) -> None:
    """Create the topic and its dead-letter topic if they are not there. Safe to call from
    every process at startup: "already exists" is the expected answer for all but one."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(client())
    wanted = [
        NewTopic(topic, num_partitions=partitions, replication_factor=1),
        NewTopic(dead_letter(topic), num_partitions=1, replication_factor=1),
    ]
    for name, future in admin.create_topics(wanted, request_timeout=15).items():
        try:
            future.result()
            logger.info("Created topic {t}", t=name)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
