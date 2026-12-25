"""Tests for event schemas: payload validation, versioning, discovery.

POST /events is tested with the Kafka publish step mocked out (no broker
in tests); the consumer's store path is tested against the same in-memory
SQLite database by pointing its SessionLocal at the test session factory.
"""

from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.kafka_consumer as kafka_consumer
from app.db import Base, get_db
from app.main import app
from app.models import Event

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


@pytest.fixture
def client():
    def override_get_db():
        db = TestingSession()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = override_get_db
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


@pytest.fixture
def no_kafka():
    """Block the real Kafka publish; record what the API tried to send."""
    with patch("app.main.publish_event") as mock_publish:
        yield mock_publish


def _post(client, body):
    return client.post("/events", json=body)


def test_valid_page_view_accepted_and_normalized(client, no_kafka):
    response = _post(
        client,
        {"event_type": "page_view", "payload": {"page": "/pricing"}, "source": "web"},
    )
    assert response.status_code == 202
    assert response.json() == {
        "status": "accepted",
        "event_type": "page_view",
        "schema_version": 1,
    }
    # The published payload is the validated one: defaults filled in.
    no_kafka.assert_called_once_with(
        "page_view", {"page": "/pricing"}, source="web", schema_version=1
    )


def test_purchase_defaults_currency(client, no_kafka):
    response = _post(
        client,
        {
            "event_type": "purchase",
            "payload": {"order_id": "ord-1", "amount": 49.99},
        },
    )
    assert response.status_code == 202
    published = no_kafka.call_args.args[1]
    assert published == {"order_id": "ord-1", "amount": 49.99, "currency": "USD"}


def test_missing_required_field_rejected(client, no_kafka):
    response = _post(client, {"event_type": "page_view", "payload": {}})
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["page"]
    no_kafka.assert_not_called()


def test_wrong_types_and_ranges_rejected(client, no_kafka):
    cases = [
        {"event_type": "purchase", "payload": {"order_id": "o1", "amount": -5}},
        {"event_type": "purchase", "payload": {"order_id": "o1", "amount": "free"}},
        {
            "event_type": "purchase",
            "payload": {"order_id": "o1", "amount": 10, "currency": "usd"},
        },
        {"event_type": "purchase", "payload": {"order_id": "o1", "amount": 10, "items": 0}},
        {"event_type": "click", "payload": {"element": ""}},
        {"event_type": "signup", "payload": {}},
    ]
    for body in cases:
        assert _post(client, body).status_code == 422, body
    no_kafka.assert_not_called()


def test_extra_field_rejected(client, no_kafka):
    response = _post(
        client,
        {"event_type": "page_view", "payload": {"page": "/a", "pag": "/b"}},
    )
    assert response.status_code == 422
    assert "extra" in response.json()["detail"][0]["type"]
    no_kafka.assert_not_called()


def test_unknown_event_type_passes_through(client, no_kafka):
    response = _post(
        client,
        {"event_type": "custom_event", "payload": {"anything": [1, 2, 3]}},
    )
    assert response.status_code == 202
    no_kafka.assert_called_once_with(
        "custom_event", {"anything": [1, 2, 3]}, source="api", schema_version=1
    )


def test_unknown_type_accepts_any_schema_version(client, no_kafka):
    response = _post(
        client,
        {
            "event_type": "custom_event",
            "payload": {"x": 1},
            "schema_version": 3,
        },
    )
    assert response.status_code == 202
    assert response.json()["schema_version"] == 3


def test_unknown_version_of_known_type_rejected(client, no_kafka):
    response = _post(
        client,
        {
            "event_type": "page_view",
            "payload": {"page": "/a"},
            "schema_version": 2,
        },
    )
    assert response.status_code == 422
    assert "Unknown schema version 2" in response.json()["detail"]
    assert "[1]" in response.json()["detail"]
    no_kafka.assert_not_called()


def test_schema_version_below_one_rejected_by_request_model(client, no_kafka):
    response = _post(
        client,
        {"event_type": "page_view", "payload": {"page": "/a"}, "schema_version": 0},
    )
    assert response.status_code == 422
    no_kafka.assert_not_called()


def test_list_schemas(client):
    response = client.get("/schemas")
    assert response.status_code == 200
    by_type = {item["event_type"]: item for item in response.json()}
    assert sorted(by_type) == ["click", "page_view", "purchase", "signup"]
    page_view = by_type["page_view"]["versions"]["1"]
    assert "page" in page_view["properties"]
    assert page_view["properties"]["page"]["type"] == "string"
    assert page_view["required"] == ["page"]
    purchase = by_type["purchase"]["versions"]["1"]
    assert purchase["properties"]["currency"]["default"] == "USD"


def test_get_one_schema(client):
    response = client.get("/schemas/purchase")
    assert response.status_code == 200
    body = response.json()
    assert body["event_type"] == "purchase"
    assert set(body["versions"]) == {"1"}
    assert "amount" in body["versions"]["1"]["properties"]


def test_get_unknown_schema_returns_404(client):
    response = client.get("/schemas/no_such_type")
    assert response.status_code == 404


def test_get_events_includes_schema_version(client):
    db = TestingSession()
    try:
        db.add(
            Event(
                event_type="page_view",
                source="web",
                payload={"page": "/a"},
                schema_version=2,
            )
        )
        db.commit()
    finally:
        db.close()
    response = client.get("/events")
    assert response.status_code == 200
    assert response.json()["events"][0]["schema_version"] == 2


def test_consumer_stores_validated_event_with_version(monkeypatch):
    monkeypatch.setattr(kafka_consumer, "SessionLocal", TestingSession)
    event = kafka_consumer.store_event(
        {
            "event_type": "purchase",
            "source": "web",
            "payload": {"order_id": "ord-9", "amount": 12.5},
            "schema_version": 1,
        }
    )
    assert event.schema_version == 1
    assert event.payload == {"order_id": "ord-9", "amount": 12.5, "currency": "USD"}


def test_consumer_defaults_schema_version_when_missing(monkeypatch):
    monkeypatch.setattr(kafka_consumer, "SessionLocal", TestingSession)
    event = kafka_consumer.store_event(
        {"event_type": "page_view", "payload": {"page": "/a"}}
    )
    assert event.schema_version == 1


def test_consumer_rejects_invalid_payload(monkeypatch):
    monkeypatch.setattr(kafka_consumer, "SessionLocal", TestingSession)
    with pytest.raises(ValidationError):
        kafka_consumer.store_event(
            {"event_type": "page_view", "payload": {"referrer": "/home"}}
        )
    db = TestingSession()
    try:
        assert db.execute(select(Event)).scalars().all() == []
    finally:
        db.close()
