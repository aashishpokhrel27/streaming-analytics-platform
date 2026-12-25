"""Kafka producer: publish events to the configured topic."""

import json
import logging
from typing import Any

from kafka import KafkaProducer

from .config import settings
from .observability import events_published_total

logger = logging.getLogger(__name__)

_producer: KafkaProducer | None = None


def get_producer() -> KafkaProducer:
    """Return a lazily created, process-wide Kafka producer."""
    global _producer
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
            acks="all",
            retries=3,
        )
    return _producer


def publish_event(
    event_type: str,
    payload: dict[str, Any],
    source: str = "api",
    schema_version: int = 1,
) -> None:
    """Publish one event to the Kafka topic, blocking until acknowledged.

    Raises kafka.errors.KafkaError if the broker does not acknowledge the
    record within 10 seconds.
    """
    message = {
        "event_type": event_type,
        "source": source,
        "payload": payload,
        "schema_version": schema_version,
    }
    future = get_producer().send(settings.kafka_topic, key=event_type, value=message)
    record = future.get(timeout=10)
    events_published_total.labels(event_type=event_type).inc()
    logger.info(
        "Published event type=%s to topic=%s partition=%s offset=%s",
        event_type,
        record.topic,
        record.partition,
        record.offset,
        extra={
            "event_type": event_type,
            "topic": record.topic,
            "partition": record.partition,
            "offset": record.offset,
        },
    )


def publish_dead_letter(dead_letter: dict[str, Any]) -> None:
    """Publish one dead-letter envelope to the DLQ topic.

    The envelope is built by the consumer (see
    :func:`app.kafka_consumer.build_dead_letter`): the original message,
    the error that killed it, and where it came from, so a failed event
    can be inspected and replayed instead of silently disappearing.
    Raises kafka.errors.KafkaError if the broker does not acknowledge
    the record within 10 seconds.
    """
    future = get_producer().send(
        settings.kafka_dlq_topic, key="dead-letter", value=dead_letter
    )
    record = future.get(timeout=10)
    logger.info(
        "Published dead letter to topic=%s partition=%s offset=%s",
        record.topic,
        record.partition,
        record.offset,
    )


def close_producer() -> None:
    """Flush and close the shared producer, if one was created."""
    global _producer
    if _producer is not None:
        _producer.flush()
        _producer.close()
        _producer = None
