"""Tests for the health endpoint."""

from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_health_returns_ok():
    response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["service"] == "streaming-analytics-platform"


def test_unknown_route_returns_404():
    response = client.get("/does-not-exist")
    assert response.status_code == 404
