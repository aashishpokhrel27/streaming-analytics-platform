"""Kafka consumer: read events from the topic and store them in Postgres.

Run as a worker with:  python -m app.kafka_consumer
"""

import json
import logging
from typing import Any

from kafka import KafkaConsumer

from .config import settings
from .db import SessionLocal
from .models import Event

logger = logging.getLogger(__name__)


def store_event(message: dict[str, Any]) -> Event:
    """Persist one consumed event message and return the stored row."""
    db = SessionLocal()
    try:
        event = Event(
            event_type=message["event_type"],
            source=message.get("source", "api"),
            payload=message.get("payload"),
        )
        db.add(event)
        db.commit()
        db.refresh(event)
        return event
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def consume_events(stop_after: int | None = None) -> int:
    """Consume events forever (or until `stop_after` records) and store them.

    Returns the number of events stored. `stop_after` is used by tests and
    one-off runs; in production the consumer runs until the process stops.
    """
    consumer = KafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
        group_id=settings.kafka_consumer_group,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )
    stored = 0
    try:
        for record in consumer:
            try:
                event = store_event(record.value)
                stored += 1
                logger.info(
                    "Stored event id=%s type=%s offset=%s",
                    event.id,
                    event.event_type,
                    record.offset,
                )
            except Exception:
                logger.exception("Failed to store event at offset %s", record.offset)
            if stop_after is not None and stored >= stop_after:
                break
    finally:
        consumer.close()
    return stored


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logger.info(
        "Starting consumer for topic=%s group=%s servers=%s",
        settings.kafka_topic,
        settings.kafka_consumer_group,
        settings.kafka_bootstrap_servers,
    )
    consume_events()
