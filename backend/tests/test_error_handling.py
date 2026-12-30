"""Tests for consumer error handling: retries and the dead-letter topic.

The real Kafka broker is faked out (no broker in tests); the consumer's
store path is tested against the same in-memory SQLite database by
pointing its SessionLocal at the test session factory.
"""

import json
import time
from datetime import datetime
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.kafka_consumer as kafka_consumer
from app.db import Base
from app.models import Event
from app.kafka_producer import publish_dead_letter

TEST_ENGINE = create_engine(
    "sqlite://",
    connect_args={"check_same_thread": False},
    poolclass=StaticPool,
)
TestingSession = sessionmaker(bind=TEST_ENGINE)


@pytest.fixture(autouse=True)
def _test_db():
    Base.metadata.create_all(bind=TEST_ENGINE)
    yield
    Base.metadata.drop_all(bind=TEST_ENGINE)


@pytest.fixture(autouse=True)
def _test_session(monkeypatch):
    monkeypatch.setattr(kafka_consumer, "SessionLocal", TestingSession)


@pytest.fixture
def dlq(monkeypatch):
    """Capture dead-letter envelopes instead of publishing them."""
    sent = []
    monkeypatch.setattr(kafka_consumer, "publish_dead_letter", sent.append)
    return sent


@pytest.fixture
def sleeps(monkeypatch):
    """Capture retry delays instead of actually sleeping."""
    delays = []
    monkeypatch.setattr(time, "sleep", delays.append)
    return delays


class FakeRecord:
    def __init__(self, value, offset=0, topic="events", partition=0):
        self.value = value
        self.offset = offset
        self.topic = topic
        self.partition = partition


class FakeConsumer:
    """Stand-in for KafkaConsumer: yields records, tracks commits."""

    def __init__(self, records):
        self._records = records
        self.commits = 0
        self.closed = False
        self.kwargs = None

    def __iter__(self):
        return iter(self._records)

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True


def _record(message, offset=0):
    return FakeRecord(json.dumps(message).encode(), offset=offset)


def _consume(records, monkeypatch, **kwargs):
    """Run consume_events against a fake consumer; return (stored, fake)."""
    fake = FakeConsumer(records)
    captured = {}

    def fake_factory(*args, **kw):
        captured.update(kw)
        return fake

    monkeypatch.setattr(kafka_consumer, "KafkaConsumer", fake_factory)
    stored = kafka_consumer.consume_events(**kwargs)
    return stored, fake, captured


def _valid_page_view():
    return {
        "event_type": "page_view",
        "source": "web",
        "payload": {"page": "/pricing"},
        "schema_version": 1,
    }


def _row_count():
    with TestingSession() as db:
        return len(db.execute(select(Event)).scalars().all())


def test_defaults():
    assert kafka_consumer.settings.kafka_dlq_topic == "events.dlq"
    assert kafka_consumer.settings.consumer_max_retries == 3
    assert kafka_consumer.settings.consumer_retry_backoff_seconds == 1.0


def test_valid_event_stored_and_committed(monkeypatch, dlq):
    stored, fake, kwargs = _consume([_record(_valid_page_view())], monkeypatch)
    assert stored == 1
    assert fake.commits == 1
    assert fake.closed
    assert kwargs["enable_auto_commit"] is False
    assert dlq == []
    assert _row_count() == 1


def test_unknown_event_type_still_stored(monkeypatch, dlq):
    message = {
        "event_type": "scroll_depth",
        "source": "web",
        "payload": {"depth": 0.8},
        "schema_version": 1,
    }
    stored, fake, _ = _consume([_record(message)], monkeypatch)
    assert stored == 1
    assert dlq == []


def test_invalid_payload_goes_straight_to_dlq(monkeypatch, dlq, sleeps):
    message = {
        "event_type": "purchase",
        "source": "web",
        "payload": {"order_id": "o1", "amount": -5},
        "schema_version": 1,
    }
    stored, fake, _ = _consume([_record(message, offset=7)], monkeypatch)
    assert stored == 0
    assert fake.commits == 1  # handled records are committed, not replayed
    assert sleeps == []  # permanent failure: no retries
    assert len(dlq) == 1
    envelope = dlq[0]
    assert envelope["error_type"] == "ValidationError"
    assert envelope["original_message"] == message
    assert envelope["source_topic"] == "events"
    assert envelope["source_partition"] == 0
    assert envelope["source_offset"] == 7
    assert envelope["attempts"] == 0
    datetime.fromisoformat(envelope["failed_at"])
    assert _row_count() == 0


def test_unknown_schema_version_goes_to_dlq(monkeypatch, dlq):
    message = _valid_page_view()
    message["schema_version"] = 99
    stored, _, _ = _consume([_record(message)], monkeypatch)
    assert stored == 0
    assert len(dlq) == 1
    assert dlq[0]["error_type"] == "UnknownSchemaVersionError"
    assert "99" in dlq[0]["error"]


def test_malformed_json_goes_to_dlq(monkeypatch, dlq, sleeps):
    record = FakeRecord(b"not json {", offset=3)
    stored, fake, _ = _consume([record], monkeypatch)
    assert stored == 0
    assert fake.commits == 1
    assert sleeps == []
    assert len(dlq) == 1
    assert dlq[0]["error_type"] == "DeserializationError"
    assert dlq[0]["original_message"] == "not json {"
    assert dlq[0]["source_offset"] == 3


def test_non_object_json_goes_to_dlq(monkeypatch, dlq):
    record = FakeRecord(b"[1, 2, 3]", offset=4)
    stored, _, _ = _consume([record], monkeypatch)
    assert stored == 0
    assert len(dlq) == 1
    assert dlq[0]["error_type"] == "DeserializationError"


def test_missing_event_type_goes_to_dlq(monkeypatch, dlq):
    stored, _, _ = _consume([_record({"payload": {"page": "/"}})], monkeypatch)
    assert stored == 0
    assert len(dlq) == 1
    assert dlq[0]["error_type"] == "KeyError"


def test_transient_failure_retried_then_stored(monkeypatch, dlq, sleeps):
    real_store = kafka_consumer.store_event
    calls = {"n": 0}

    def flaky(message):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise SQLAlchemyError("connection lost")
        return real_store(message)

    monkeypatch.setattr(kafka_consumer, "store_event", flaky)
    stored, fake, _ = _consume([_record(_valid_page_view())], monkeypatch)
    assert stored == 1
    assert calls["n"] == 3  # first try plus two retries
    assert sleeps == [1.0, 2.0]  # backoff doubles: 1s, then 2s
    assert dlq == []
    assert _row_count() == 1


def test_transient_failure_exhausted_goes_to_dlq(monkeypatch, dlq, sleeps):
    def always_down(message):
        raise SQLAlchemyError("connection lost")

    monkeypatch.setattr(kafka_consumer, "store_event", always_down)
    stored, fake, _ = _consume([_record(_valid_page_view(), offset=9)], monkeypatch)
    assert stored == 0
    assert fake.commits == 1
    assert sleeps == [1.0, 2.0, 4.0]  # three retries, exponential backoff
    assert len(dlq) == 1
    assert dlq[0]["error_type"] == "SQLAlchemyError"
    assert dlq[0]["attempts"] == 3
    assert dlq[0]["original_message"] == _valid_page_view()


def test_stop_after_counts_handled_records(monkeypatch, dlq):
    bad = {
        "event_type": "purchase",
        "payload": {"order_id": "o1", "amount": -1},
        "schema_version": 1,
    }
    records = [_record(_valid_page_view(), offset=0), _record(bad, offset=1)]
    stored, fake, _ = _consume(records, monkeypatch, stop_after=2)
    assert stored == 1
    assert len(dlq) == 1
    assert fake.commits == 2


def test_dlq_publish_failure_does_not_wedge_consumer(monkeypatch, dlq):
    def broker_down(envelope):
        raise RuntimeError("broker down")

    monkeypatch.setattr(kafka_consumer, "publish_dead_letter", broker_down)
    bad = {
        "event_type": "purchase",
        "payload": {"order_id": "o1", "amount": -1},
        "schema_version": 1,
    }
    records = [_record(bad, offset=0), _record(_valid_page_view(), offset=1)]
    stored, fake, _ = _consume(records, monkeypatch)
    assert stored == 1  # the good record after the bad one still stores
    assert fake.commits == 2  # both offsets committed; no infinite replay


def test_publish_dead_letter_uses_dlq_topic(monkeypatch):
    sent = []

    class FakeProducer:
        def send(self, topic, key=None, value=None):
            sent.append({"topic": topic, "key": key, "value": value})

            class Future:
                def get(self, timeout=None):
                    return SimpleNamespace(topic=topic, partition=0, offset=42)

            return Future()

    monkeypatch.setattr(
        "app.kafka_producer.get_producer", lambda: FakeProducer()
    )
    envelope = {"original_message": {"event_type": "page_view"}, "error": "boom"}
    publish_dead_letter(envelope)
    assert len(sent) == 1
    assert sent[0]["topic"] == "events.dlq"
    assert sent[0]["value"] == envelope
