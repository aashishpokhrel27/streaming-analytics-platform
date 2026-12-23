"""Tests for GET /events (filters, time range, pagination).

The endpoint reads from Postgres in production; here the `get_db`
dependency is overridden with an in-memory SQLite database so the tests
run without any external service.
"""

from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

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


def _seed(*events):
    db = TestingSession()
    try:
        for event_type, source, payload, received_at in events:
            db.add(
                Event(
                    event_type=event_type,
                    source=source,
                    payload=payload,
                    received_at=received_at,
                )
            )
        db.commit()
    finally:
        db.close()


def _utc(year, month, day, hour=0, minute=0):
    return datetime(year, month, day, hour, minute, tzinfo=timezone.utc)


def test_list_returns_newest_first_with_total(client):
    _seed(
        ("page_view", "web", {"page": "/a"}, _utc(2026, 12, 17, 9, 0)),
        ("click", "web", {"page": "/b"}, _utc(2026, 12, 17, 10, 0)),
        ("page_view", "mobile", {"page": "/c"}, _utc(2026, 12, 17, 11, 0)),
    )
    response = client.get("/events")
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 3
    assert body["limit"] == 50
    assert body["offset"] == 0
    assert [e["event_type"] for e in body["events"]] == [
        "page_view",
        "click",
        "page_view",
    ]
    assert [e["source"] for e in body["events"]] == ["mobile", "web", "web"]
    assert body["events"][0]["payload"] == {"page": "/c"}


def test_filter_by_event_type(client):
    _seed(
        ("page_view", "web", {}, _utc(2026, 12, 17, 9, 0)),
        ("click", "web", {}, _utc(2026, 12, 17, 10, 0)),
        ("page_view", "web", {}, _utc(2026, 12, 17, 11, 0)),
    )
    response = client.get("/events", params={"event_type": "click"})
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["events"][0]["event_type"] == "click"


def test_filter_by_source(client):
    _seed(
        ("page_view", "web", {}, _utc(2026, 12, 17, 9, 0)),
        ("page_view", "mobile", {}, _utc(2026, 12, 17, 10, 0)),
    )
    response = client.get("/events", params={"source": "mobile"})
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["events"][0]["source"] == "mobile"


def test_filter_by_time_range(client):
    _seed(
        ("page_view", "web", {}, _utc(2026, 12, 17, 9, 0)),
        ("page_view", "web", {}, _utc(2026, 12, 17, 10, 0)),
        ("page_view", "web", {}, _utc(2026, 12, 17, 11, 0)),
    )
    response = client.get(
        "/events",
        params={
            "start": "2026-12-17T09:30:00Z",
            "end": "2026-12-17T10:30:00Z",
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["events"][0]["received_at"] == "2026-12-17T10:00:00Z"


def test_pagination_limit_and_offset(client):
    _seed(
        *[
            ("page_view", "web", {"n": i}, _utc(2026, 12, 17, 9, i))
            for i in range(5)
        ]
    )
    first = client.get("/events", params={"limit": 2, "offset": 0})
    assert first.status_code == 200
    assert first.json()["total"] == 5
    assert [e["payload"]["n"] for e in first.json()["events"]] == [4, 3]

    second = client.get("/events", params={"limit": 2, "offset": 2})
    assert second.status_code == 200
    assert [e["payload"]["n"] for e in second.json()["events"]] == [2, 1]

    last = client.get("/events", params={"limit": 2, "offset": 4})
    assert last.status_code == 200
    assert [e["payload"]["n"] for e in last.json()["events"]] == [0]


def test_empty_result_when_nothing_matches(client):
    _seed(("page_view", "web", {}, _utc(2026, 12, 17, 9, 0)))
    response = client.get("/events", params={"event_type": "purchase"})
    assert response.status_code == 200
    assert response.json() == {
        "events": [],
        "total": 0,
        "limit": 50,
        "offset": 0,
    }


def test_invalid_pagination_rejected(client):
    assert client.get("/events", params={"limit": 0}).status_code == 422
    assert client.get("/events", params={"limit": 101}).status_code == 422
    assert client.get("/events", params={"offset": -1}).status_code == 422


def test_start_after_end_rejected(client):
    response = client.get(
        "/events",
        params={
            "start": "2026-12-17T11:00:00Z",
            "end": "2026-12-17T10:00:00Z",
        },
    )
    assert response.status_code == 422
