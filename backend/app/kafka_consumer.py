"""Kafka consumer: read events from the topic and store them in Postgres.

Run as a worker with:  python -m app.kafka_consumer

Error handling: a record that cannot be stored is retried when the
failure looks transient (the database is briefly unreachable, for
example) and sent to the dead-letter topic ``events.dlq`` when it is
permanent (a payload that fails schema validation, a malformed message)
or when the retries run out. Nothing is dropped silently: every record
ends up stored, in the dead-letter topic, or logged as a dead-letter
failure. Offsets are committed manually, only after a record has been
handled, so a crash mid-retry replays the record instead of losing it.
"""

import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaConsumer
from pydantic import ValidationError

from .config import settings
from .db import SessionLocal
from .kafka_producer import publish_dead_letter
from .logging_config import setup_logging
from .models import Event
from .observability import events_dead_lettered_total, events_stored_total
from .schemas import UnknownSchemaVersionError, validate_event

logger = logging.getLogger(__name__)


class DeserializationError(ValueError):
    """Raised when a record value is not decodable JSON, or not an object."""


# Failures that retrying will not fix: the record itself is bad. Anything
# else (a database error, a broker hiccup) is treated as transient and
# retried; if the retries run out it still lands in the dead-letter topic.
PERMANENT_ERROR_TYPES = (
    ValidationError,
    UnknownSchemaVersionError,
    DeserializationError,
    KeyError,  # a message without event_type, for example
    TypeError,  # an unhashable event_type, for example
)


def is_permanent_error(exc: BaseException) -> bool:
    """Return True when retrying this failure cannot help."""
    return isinstance(exc, PERMANENT_ERROR_TYPES)


def decode_record_value(raw: bytes) -> dict[str, Any]:
    """Decode one record value into the message dict it should be.

    Raises :class:`DeserializationError` for bytes that are not JSON or
    for JSON that is not an object; both are poison messages, and the
    caller dead-letters them instead of crashing the consumer.
    """
    if isinstance(raw, str):
        text = raw
    elif isinstance(raw, bytes):
        text = raw.decode("utf-8", errors="replace")
    else:
        raise DeserializationError(
            f"Record value is {type(raw).__name__}, not bytes"
        )
    try:
        message = json.loads(text)
    except json.JSONDecodeError as exc:
        raise DeserializationError(f"Record value is not valid JSON: {exc}") from exc
    if not isinstance(message, dict):
        raise DeserializationError(
            f"Record value is JSON {type(message).__name__}, not an object"
        )
    return message


def build_dead_letter(
    record: Any,
    original_value: Any,
    error: BaseException,
    attempts: int,
) -> dict[str, Any]:
    """Build the dead-letter envelope for a record that could not be stored.

    The envelope keeps the original message untouched, so the event can be
    inspected and replayed, plus where it came from and why it failed.
    """
    return {
        "original_message": original_value,
        "error_type": type(error).__name__,
        "error": str(error),
        "source_topic": record.topic,
        "source_partition": record.partition,
        "source_offset": record.offset,
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }


def send_to_dead_letter(
    record: Any,
    original_value: Any,
    error: BaseException,
    attempts: int,
) -> None:
    """Publish a failed record to the dead-letter topic.

    If even the dead-letter publish fails, log it loudly and move on: a
    record that cannot be stored or dead-lettered must not wedge the
    consumer, but losing it has to be visible.
    """
    envelope = build_dead_letter(record, original_value, error, attempts)
    try:
        publish_dead_letter(envelope)
    except Exception:
        logger.exception(
            "Could not publish dead letter for offset %s; record will be lost",
            record.offset,
            extra={"offset": record.offset, "error_type": type(error).__name__},
        )
        return
    events_dead_lettered_total.labels(error_type=type(error).__name__).inc()
    logger.warning(
        "Sent offset %s to dead-letter topic after %s attempt(s): %s: %s",
        record.offset,
        attempts,
        type(error).__name__,
        error,
        extra={
            "offset": record.offset,
            "attempts": attempts,
            "error_type": type(error).__name__,
        },
    )


def store_event(message: dict[str, Any]) -> Event:
    """Validate and persist one consumed event message, returning the row.

    The payload is re-validated here even though the API already checked
    it: a producer writing straight to the topic bypasses the API, and a
    bad payload must not reach the table. Raises
    pydantic.ValidationError (or UnknownSchemaVersionError) for a payload
    that does not match its schema; the consumer loop logs that and moves
    on to the next record.
    """
    payload = validate_event(
        message["event_type"],
        message.get("payload"),
        message.get("schema_version", 1),
    )
    db = SessionLocal()
    try:
        event = Event(
            event_type=message["event_type"],
            source=message.get("source", "api"),
            payload=payload,
            schema_version=message.get("schema_version", 1),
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


def handle_record(record: Any) -> str:
    """Store one consumed record, retrying transient failures.

    Returns "stored" when the event reached Postgres and "dead_lettered"
    when it went to the dead-letter topic instead (permanent failure, or
    retries exhausted). The offset is committed by the caller only after
    this returns, so a crash mid-retry replays the record.
    """
    try:
        message = decode_record_value(record.value)
    except DeserializationError as exc:
        # Poison message: undecodable bytes, or JSON that is not an object.
        # Keep the raw text so the dead letter still shows what arrived.
        raw = record.value
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        send_to_dead_letter(record, raw, exc, attempts=0)
        return "dead_lettered"

    attempts = 0
    while True:
        try:
            event = store_event(message)
            events_stored_total.labels(event_type=event.event_type).inc()
            logger.info(
                "Stored event id=%s type=%s offset=%s",
                event.id,
                event.event_type,
                record.offset,
                extra={
                    "event_id": event.id,
                    "event_type": event.event_type,
                    "offset": record.offset,
                },
            )
            return "stored"
        except Exception as exc:
            if is_permanent_error(exc) or attempts >= settings.consumer_max_retries:
                send_to_dead_letter(record, message, exc, attempts)
                return "dead_lettered"
            attempts += 1
            delay = settings.consumer_retry_backoff_seconds * (2 ** (attempts - 1))
            logger.warning(
                "Transient store failure at offset %s "
                "(retry %s of %s): %s: %s; retrying in %.1fs",
                record.offset,
                attempts,
                settings.consumer_max_retries,
                type(exc).__name__,
                exc,
                delay,
                extra={
                    "offset": record.offset,
                    "attempts": attempts,
                    "error_type": type(exc).__name__,
                    "retry_delay_seconds": round(delay, 1),
                },
            )
            time.sleep(delay)


def consume_events(stop_after: int | None = None) -> int:
    """Consume events forever (or until `stop_after` records are handled).

    Returns the number of events stored. `stop_after` counts handled
    records (stored plus dead-lettered) and is used by tests and one-off
    runs; in production the consumer runs until the process stops.
    Offsets are committed manually, one record at a time, only after the
    record has been stored or dead-lettered.
    """
    consumer = KafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
        group_id=settings.kafka_consumer_group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    stored = 0
    dead_lettered = 0
    try:
        for record in consumer:
            outcome = handle_record(record)
            if outcome == "stored":
                stored += 1
            else:
                dead_lettered += 1
            consumer.commit()
            if stop_after is not None and stored + dead_lettered >= stop_after:
                break
    finally:
        consumer.close()
    logger.info(
        "Consumer stopped: stored=%s dead_lettered=%s", stored, dead_lettered
    )
    return stored


if __name__ == "__main__":
    setup_logging()
    logger.info(
        "Starting consumer for topic=%s group=%s servers=%s "
        "dlq_topic=%s max_retries=%s retry_backoff_seconds=%s",
        settings.kafka_topic,
        settings.kafka_consumer_group,
        settings.kafka_bootstrap_servers,
        settings.kafka_dlq_topic,
        settings.consumer_max_retries,
        settings.consumer_retry_backoff_seconds,
        extra={
            "topic": settings.kafka_topic,
            "consumer_group": settings.kafka_consumer_group,
            "dlq_topic": settings.kafka_dlq_topic,
            "max_retries": settings.consumer_max_retries,
        },
    )
    consume_events()
