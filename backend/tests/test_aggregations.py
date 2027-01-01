"""Tests for GET /stats/by-type and GET /stats/throughput.

Same in-memory SQLite setup as test_events.py: the aggregation queries
are written to work on both SQLite and Postgres, so the SQL GROUP BY
logic is exercised here and Postgres compatibility is covered by the
dialect branch in `app.aggregations._bucket_epoch`.
"""

from datetime import datetime, timedelta, timezone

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


def test_by_type_counts_most_common_first(client):
    _seed(
        ("page_view", "web", {}, _utc(2026, 12, 20, 9, 0)),
        ("click", "web", {}, _utc(2026, 12, 20, 9, 1)),
        ("page_view", "mobile", {}, _utc(2026, 12, 20, 9, 2)),
        ("page_view", "web", {}, _utc(2026, 12, 20, 9, 3)),
        ("purchase", "web", {}, _utc(2026, 12, 20, 9, 4)),
    )
    response = client.get("/stats/by-type")
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 5
    assert body["by_type"] == [
        {"event_type": "page_view", "count": 3},
        {"event_type": "click", "count": 1},
        {"event_type": "purchase", "count": 1},
    ]


def test_by_type_empty_when_no_events(client):
    response = client.get("/stats/by-type")
    assert response.status_code == 200
    assert response.json() == {"total": 0, "by_type": []}


def test_by_type_source_and_time_filters(client):
    _seed(
        ("page_view", "web", {}, _utc(2026, 12, 20, 9, 0)),
        ("page_view", "mobile", {}, _utc(2026, 12, 20, 10, 0)),
        ("click", "web", {}, _utc(2026, 12, 20, 11, 0)),
    )
    response = client.get("/stats/by-type", params={"source": "web"})
    assert response.json()["by_type"] == [
        {"event_type": "click", "count": 1},
        {"event_type": "page_view", "count": 1},
    ]

    response = client.get(
        "/stats/by-type",
        params={"start": "2026-12-20T09:30:00Z", "end": "2026-12-20T10:30:00Z"},
    )
    assert response.json() == {
        "total": 1,
        "by_type": [{"event_type": "page_view", "count": 1}],
    }


def _bucket_index(when: datetime, bucket_seconds: int) -> int:
    return int(when.timestamp()) // bucket_seconds


def test_throughput_groups_events_into_buckets(client):
    now = datetime.now(timezone.utc)
    # Anchor the events to clock-aligned buckets: two events inside the
    # bucket 5 minutes ago, one inside the bucket 2 minutes ago. Placing
    # them at `now - 5min` and `now - 5min - 10s` directly flakes whenever
    # the test runs within 10s after a minute boundary, because the two
    # events then straddle the boundary into different buckets.
    five_ago = now.replace(second=0, microsecond=0) - timedelta(minutes=5)
    two_ago = now.replace(second=0, microsecond=0) - timedelta(minutes=2)
    _seed(
        ("page_view", "web", {}, five_ago + timedelta(seconds=30)),
        ("click", "web", {}, five_ago + timedelta(seconds=20)),
        ("page_view", "web", {}, two_ago + timedelta(seconds=30)),
    )
    response = client.get(
        "/stats/throughput",
        params={"window_minutes": 15, "bucket_seconds": 60},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["window_minutes"] == 15
    assert body["bucket_seconds"] == 60
    counts = {
        _bucket_index(
            datetime.fromisoformat(b["bucket_start"].replace("Z", "+00:00")), 60
        ): b["count"]
        for b in body["buckets"]
    }
    assert sum(counts.values()) == 3
    assert counts[_bucket_index(five_ago, 60)] == 2
    assert counts[_bucket_index(two_ago, 60)] == 1


def test_throughput_fills_empty_buckets_with_zero(client):
    response = client.get(
        "/stats/throughput",
        params={"window_minutes": 5, "bucket_seconds": 60},
    )
    assert response.status_code == 200
    body = response.json()
    # A 5-minute window at 60s buckets is 5 or 6 buckets (the window is
    # aligned down to a clock boundary, so it can span one extra bucket).
    assert 5 <= len(body["buckets"]) <= 6
    assert all(b["count"] == 0 for b in body["buckets"])
    starts = [
        datetime.fromisoformat(b["bucket_start"].replace("Z", "+00:00"))
        for b in body["buckets"]
    ]
    assert starts == sorted(starts)
    assert all(s.second == 0 for s in starts)


def test_throughput_source_filter_and_validation(client):
    now = datetime.now(timezone.utc)
    _seed(
        ("page_view", "web", {}, now - timedelta(minutes=1)),
        ("page_view", "mobile", {}, now - timedelta(minutes=1)),
    )
    response = client.get(
        "/stats/throughput",
        params={"window_minutes": 15, "bucket_seconds": 60, "source": "mobile"},
    )
    assert response.status_code == 200
    assert sum(b["count"] for b in response.json()["buckets"]) == 1

    assert (
        client.get(
            "/stats/throughput",
            params={"window_minutes": 15, "bucket_seconds": 7},
        ).status_code
        == 422
    )
    assert (
        client.get(
            "/stats/throughput", params={"window_minutes": 0}
        ).status_code
        == 422
    )
    assert (
        client.get(
            "/stats/throughput", params={"window_minutes": 1441}
        ).status_code
        == 422
    )
