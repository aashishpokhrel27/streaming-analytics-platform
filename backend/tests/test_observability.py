"""Tests for observability: structured JSON logging, /metrics, request
timing, and the pipeline counters.

The Prometheus counters live on the process-global registry, so tests
assert on the change (delta) a request causes rather than on absolute
values: other tests in the same process also make requests.
"""

import io
import json
import logging
import re
import uuid
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.kafka_consumer as kafka_consumer
import app.kafka_producer as kafka_producer
from app.config import settings
from app.db import Base
from app.kafka_consumer import handle_record
from app.kafka_producer import publish_event
from app.logging_config import JsonFormatter
from app.main import app
from app.observability import metrics as metrics_endpoint


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


def _metric_value(body: str, name: str, labels: dict[str, str]) -> float:
    """Read one sample from Prometheus exposition text, or 0 if absent."""
    for line in body.splitlines():
        if not line.startswith(name + "{"):
            continue
        label_part, _, value = line.partition("} ")
        parsed = dict(re.findall(r'(\w+)="([^"]*)"', label_part))
        if all(parsed.get(key) == val for key, val in labels.items()):
            return float(value)
    return 0.0


def _metrics_text(client) -> str:
    return client.get("/metrics").text


# --- Request timing and ids -------------------------------------------------


def test_response_carries_request_id_and_process_time(client):
    response = client.get("/health")
    assert response.status_code == 200
    request_id = uuid.UUID(response.headers["X-Request-ID"])
    assert str(request_id) == response.headers["X-Request-ID"]
    process_time = float(response.headers["X-Process-Time"])
    assert process_time >= 0


def test_request_ids_differ_between_requests(client):
    first = client.get("/health").headers["X-Request-ID"]
    second = client.get("/health").headers["X-Request-ID"]
    assert first != second


def test_caller_supplied_request_id_is_echoed(client):
    response = client.get("/health", headers={"X-Request-ID": "trace-123"})
    assert response.headers["X-Request-ID"] == "trace-123"


# --- /metrics endpoint -------------------------------------------------------


def test_metrics_endpoint_returns_prometheus_text(client):
    response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert "http_requests_total" in response.text
    assert "http_request_duration_seconds" in response.text
    assert "process_cpu_seconds_total" in response.text


def test_http_requests_total_counts_requests(client):
    before = _metric_value(
        _metrics_text(client),
        "http_requests_total",
        {"method": "GET", "route": "/health", "status": "200"},
    )
    for _ in range(3):
        client.get("/health")
    after = _metric_value(
        _metrics_text(client),
        "http_requests_total",
        {"method": "GET", "route": "/health", "status": "200"},
    )
    assert after - before == 3


def test_unknown_route_is_labelled_unknown(client):
    before = _metric_value(
        _metrics_text(client),
        "http_requests_total",
        {"method": "GET", "route": "unknown", "status": "404"},
    )
    response = client.get("/does-not-exist")
    assert response.status_code == 404
    after = _metric_value(
        _metrics_text(client),
        "http_requests_total",
        {"method": "GET", "route": "unknown", "status": "404"},
    )
    assert after - before == 1


def test_metrics_endpoint_does_not_count_itself(client):
    before = _metric_value(
        _metrics_text(client),
        "http_requests_total",
        {"method": "GET", "route": "/metrics", "status": "200"},
    )
    client.get("/metrics")
    after = _metric_value(
        _metrics_text(client),
        "http_requests_total",
        {"method": "GET", "route": "/metrics", "status": "200"},
    )
    assert after == before == 0


def test_duration_histogram_counts_requests(client):
    before = _metric_value(
        _metrics_text(client),
        "http_request_duration_seconds_count",
        {"method": "GET", "route": "/health"},
    )
    client.get("/health")
    client.get("/health")
    after = _metric_value(
        _metrics_text(client),
        "http_request_duration_seconds_count",
        {"method": "GET", "route": "/health"},
    )
    assert after - before == 2


# --- Structured JSON logging -------------------------------------------------


def test_json_formatter_emits_structured_fields():
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="app.test",
        level=logging.INFO,
        pathname="test.py",
        lineno=1,
        msg="Stored event",
        args=(),
        exc_info=None,
    )
    record.event_type = "page_view"
    line = formatter.format(record)
    parsed = json.loads(line)
    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "app.test"
    assert parsed["message"] == "Stored event"
    assert parsed["event_type"] == "page_view"
    assert "timestamp" in parsed
    assert "request_id" not in parsed


def test_request_log_line_is_structured_json_with_request_id(client):
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter())
    logger = logging.getLogger("app.observability")
    logger.addHandler(handler)
    try:
        response = client.get("/health", headers={"X-Request-ID": "trace-abc"})
        assert response.status_code == 200
    finally:
        logger.removeHandler(handler)
    lines = [json.loads(line) for line in stream.getvalue().splitlines() if line]
    assert lines, "no log lines captured"
    entry = lines[-1]
    assert entry["message"] == "Request completed"
    assert entry["method"] == "GET"
    assert entry["path"] == "/health"
    assert entry["status_code"] == 200
    assert entry["duration_ms"] >= 0
    assert entry["request_id"] == "trace-abc"


def test_default_log_level_is_info():
    assert settings.log_level == "INFO"


# --- Pipeline counters -------------------------------------------------------


def test_events_published_counter_increments(monkeypatch):
    """publish_event counts a successfully acknowledged publish."""

    class FakeFuture:
        def get(self, timeout=None):
            return SimpleNamespace(topic="events", partition=0, offset=7)

    class FakeProducer:
        def send(self, *args, **kwargs):
            return FakeFuture()

    monkeypatch.setattr(kafka_producer, "get_producer", lambda: FakeProducer())
    before = _metric_value(
        metrics_endpoint().body.decode(),
        "events_published_total",
        {"event_type": "page_view"},
    )
    publish_event("page_view", {"page": "/home"}, source="web", schema_version=1)
    after = _metric_value(
        metrics_endpoint().body.decode(),
        "events_published_total",
        {"event_type": "page_view"},
    )
    assert after - before == 1


TEST_ENGINE = create_engine(
    "sqlite://",
    connect_args={"check_same_thread": False},
    poolclass=StaticPool,
)
TestingSession = sessionmaker(bind=TEST_ENGINE)


@pytest.fixture
def _test_db():
    Base.metadata.create_all(bind=TEST_ENGINE)
    yield
    Base.metadata.drop_all(bind=TEST_ENGINE)


@pytest.fixture
def _test_session(monkeypatch):
    monkeypatch.setattr(kafka_consumer, "SessionLocal", TestingSession)


class FakeRecord:
    def __init__(self, value, offset=0, topic="events", partition=0):
        self.value = value
        self.offset = offset
        self.topic = topic
        self.partition = partition


def test_consumer_counters_for_stored_and_dead_lettered(
    _test_db, _test_session, monkeypatch
):
    """handle_record counts stored events and dead-lettered ones."""
    sent = []
    monkeypatch.setattr(kafka_consumer, "publish_dead_letter", sent.append)

    stored_before = _metric_value(
        metrics_endpoint().body.decode(),
        "events_stored_total",
        {"event_type": "page_view"},
    )
    dlq_before = _metric_value(
        metrics_endpoint().body.decode(),
        "events_dead_lettered_total",
        {"error_type": "ValidationError"},
    )

    good = FakeRecord(
        json.dumps(
            {
                "event_type": "page_view",
                "source": "web",
                "payload": {"page": "/home"},
                "schema_version": 1,
            }
        ).encode()
    )
    assert handle_record(good) == "stored"

    bad = FakeRecord(
        json.dumps(
            {
                "event_type": "purchase",
                "source": "web",
                "payload": {"order_id": "o1", "amount": -5},
                "schema_version": 1,
            }
        ).encode()
    )
    assert handle_record(bad) == "dead_lettered"
    assert len(sent) == 1

    stored_after = _metric_value(
        metrics_endpoint().body.decode(),
        "events_stored_total",
        {"event_type": "page_view"},
    )
    dlq_after = _metric_value(
        metrics_endpoint().body.decode(),
        "events_dead_lettered_total",
        {"error_type": "ValidationError"},
    )
    assert stored_after - stored_before == 1
    assert dlq_after - dlq_before == 1
