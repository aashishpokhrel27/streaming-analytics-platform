"""Tests for the Dagster orchestration (app.dagster_defs).

The Dagster services need a running daemon and webserver, so the
definitions are tested with a stubbed `dagster` module (installed in
sys.modules before app.dagster_defs is imported), the pure helpers in
app.dagster_ops are tested directly against SQLite, and the API
endpoint is tested against SQLite like the other /stats endpoints.
"""

import sys
import types
from datetime import date, datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.dagster_ops import (
    DAILY_UPSERT_SQL,
    compute_daily_counts,
    materialize_daily_counts,
    upsert_daily_counts,
)
from app.db import Base, get_db
from app.main import app
from app.models import DailyEventCount, Event

# --- Stub dagster -----------------------------------------------------------
# Installed before app.dagster_defs is imported. The stub records the
# asset keys and dependencies, the job selection, and the schedule, so
# the wiring can be asserted without Dagster installed.

STUB_STATE: dict = {}


class _StubAssetKey:
    def __init__(self, path):
        self.path = [path] if isinstance(path, str) else list(path)

    def to_user_string(self):
        return "/".join(self.path)


class _StubAsset:
    """Stands in for a Dagster AssetsDefinition: keeps its key, its
    dependencies, and the function it wraps (callable directly in tests)."""

    def __init__(self, fn, deps):
        self.fn = fn
        self.key = _StubAssetKey(fn.__name__)
        self.deps = [
            d.key if isinstance(d, _StubAsset) else d for d in (deps or [])
        ]

    def __call__(self, *args, **kwargs):
        return self.fn(*args, **kwargs)


def _asset(fn=None, *, deps=None):
    """Stub for dagster.asset: supports @asset and @asset(deps=[...])."""
    if fn is not None:
        return _StubAsset(fn, deps)

    def _decorator(wrapped):
        return _StubAsset(wrapped, deps)

    return _decorator


class _StubSelection:
    def __init__(self, name):
        self.name = name


class _StubAssetSelection:
    @staticmethod
    def all():
        return _StubSelection("all")


class _StubJob:
    def __init__(self, name, selection):
        self.name = name
        self.selection = selection


def _define_asset_job(name, selection=None):
    return _StubJob(name, selection)


class _StubSchedule:
    def __init__(self, job, cron_schedule, default_status=None):
        self.job = job
        self.cron_schedule = cron_schedule
        self.default_status = default_status


class _StubDefinitions:
    def __init__(self, assets=None, jobs=None, schedules=None):
        self.assets = assets or []
        self.jobs = jobs or []
        self.schedules = schedules or []


class _StubMetadataValue:
    @staticmethod
    def int(value):
        return value

    @staticmethod
    def text(value):
        return value


class _StubDefaultScheduleStatus:
    RUNNING = "RUNNING"
    STOPPED = "STOPPED"


def _install_dagster_stub():
    stub = types.ModuleType("dagster")
    stub.asset = _asset
    stub.AssetKey = _StubAssetKey
    stub.AssetSelection = _StubAssetSelection
    stub.DefaultScheduleStatus = _StubDefaultScheduleStatus
    stub.Definitions = _StubDefinitions
    stub.MetadataValue = _StubMetadataValue
    stub.ScheduleDefinition = _StubSchedule
    stub.define_asset_job = _define_asset_job
    stub.AssetExecutionContext = object
    sys.modules["dagster"] = stub
    return stub


_install_dagster_stub()

import app.dagster_defs as dagster_defs  # noqa: E402
from app.dagster_defs import (  # noqa: E402
    daily_event_counts,
    daily_pipeline_job,
    daily_pipeline_schedule,
    defs,
    iceberg_archive,
    stored_events,
)

# --- In-memory SQLite setup (same pattern as test_aggregations.py) --------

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


class _StubContext:
    """Minimal AssetExecutionContext: records output metadata."""

    def __init__(self):
        self.metadata = {}
        import logging

        self.log = logging.getLogger("test")

    def add_output_metadata(self, metadata):
        self.metadata.update(metadata)


def _seed_events(*events):
    db = TestingSession()
    try:
        for event_type, source, received_at in events:
            db.add(
                Event(
                    event_type=event_type,
                    source=source,
                    payload={},
                    received_at=received_at,
                )
            )
        db.commit()
    finally:
        db.close()


def _session():
    return TestingSession()


# --- Pure helpers (app.dagster_ops) -----------------------------------------

DAY_ONE = datetime(2026, 12, 30, 10, 0, tzinfo=timezone.utc)
DAY_TWO = datetime(2026, 12, 31, 10, 0, tzinfo=timezone.utc)


def test_compute_daily_counts_groups_by_day_and_type():
    _seed_events(
        ("page_view", "web", DAY_ONE),
        ("page_view", "web", DAY_ONE + timedelta(hours=2)),
        ("click", "web", DAY_ONE),
        ("page_view", "web", DAY_TWO),
    )
    rows = compute_daily_counts(_session())
    assert rows == [
        {"day": date(2026, 12, 30), "event_type": "click", "event_count": 1},
        {"day": date(2026, 12, 30), "event_type": "page_view", "event_count": 2},
        {"day": date(2026, 12, 31), "event_type": "page_view", "event_count": 1},
    ]


def test_compute_daily_counts_empty_table():
    assert compute_daily_counts(_session()) == []


def test_upsert_daily_counts_writes_and_rewrites():
    session = _session()
    rows = [
        {"day": date(2026, 12, 30), "event_type": "page_view", "event_count": 5},
        {"day": date(2026, 12, 30), "event_type": "click", "event_count": 2},
    ]
    assert upsert_daily_counts(session, rows) == 2
    assert session.query(DailyEventCount).count() == 2
    # A re-run for the same day overwrites instead of duplicating.
    upsert_daily_counts(
        session,
        [{"day": date(2026, 12, 30), "event_type": "page_view", "event_count": 9}],
    )
    assert session.query(DailyEventCount).count() == 2
    updated = (
        session.query(DailyEventCount)
        .filter_by(day=date(2026, 12, 30), event_type="page_view")
        .one()
    )
    assert updated.event_count == 9


def test_upsert_sql_is_valid_on_conflict():
    assert "ON CONFLICT (day, event_type) DO UPDATE" in DAILY_UPSERT_SQL


def test_materialize_daily_counts_end_to_end():
    _seed_events(
        ("page_view", "web", DAY_ONE),
        ("purchase", "web", DAY_ONE),
        ("page_view", "web", DAY_TWO),
    )
    session = _session()
    rows = materialize_daily_counts(session)
    assert len(rows) == 3
    assert session.query(DailyEventCount).count() == 3
    # Materializing again does not duplicate rows.
    materialize_daily_counts(session)
    assert session.query(DailyEventCount).count() == 3


# --- Asset wiring (stubbed dagster) -----------------------------------------

def test_asset_keys_and_dependencies():
    assert stored_events.key.to_user_string() == "stored_events"
    assert stored_events.deps == []
    assert daily_event_counts.key.to_user_string() == "daily_event_counts"
    assert [d.to_user_string() for d in daily_event_counts.deps] == [
        "stored_events"
    ]
    assert iceberg_archive.key.to_user_string() == "iceberg_archive"
    assert [d.to_user_string() for d in iceberg_archive.deps] == [
        "stored_events"
    ]


def test_job_selects_all_assets():
    assert daily_pipeline_job.name == "daily_pipeline_job"
    assert daily_pipeline_job.selection.name == "all"


def test_schedule_runs_daily_at_2am_utc():
    assert daily_pipeline_schedule.job is daily_pipeline_job
    assert daily_pipeline_schedule.cron_schedule == "0 2 * * *"
    assert daily_pipeline_schedule.default_status == "RUNNING"


def test_definitions_include_assets_job_and_schedule():
    assert {a.key.to_user_string() for a in defs.assets} == {
        "stored_events",
        "daily_event_counts",
        "iceberg_archive",
    }
    assert defs.jobs == [daily_pipeline_job]
    assert defs.schedules == [daily_pipeline_schedule]


# --- Asset bodies (stub context, stubbed session factory) -------------------

@pytest.fixture
def _stub_session_factory(monkeypatch):
    monkeypatch.setattr(dagster_defs, "SessionLocal", TestingSession)


def test_stored_events_asset_reports_counts(_stub_session_factory):
    _seed_events(
        ("page_view", "web", DAY_ONE),
        ("click", "web", DAY_TWO),
    )
    context = _StubContext()
    result = stored_events.fn(context)
    assert result["total_events"] == 2
    assert result["latest_event_id"] == 2
    # SQLite stores datetimes without the timezone, so the round-tripped
    # value is naive; compare against the naive form of what was seeded.
    assert result["latest_received_at"] == DAY_TWO.replace(tzinfo=None).isoformat()
    assert context.metadata["total_events"] == 2


def test_stored_events_asset_empty_table(_stub_session_factory):
    context = _StubContext()
    result = stored_events.fn(context)
    assert result == {
        "total_events": 0,
        "latest_event_id": None,
        "latest_received_at": None,
    }


def test_daily_event_counts_asset_writes_table(_stub_session_factory):
    _seed_events(
        ("page_view", "web", DAY_ONE),
        ("page_view", "web", DAY_ONE + timedelta(hours=1)),
        ("click", "web", DAY_TWO),
    )
    context = _StubContext()
    rows = daily_event_counts.fn(context)
    assert len(rows) == 2
    assert context.metadata["rows_written"] == 2
    assert context.metadata["days"] == 2
    session = _session()
    assert session.query(DailyEventCount).count() == 2


def test_iceberg_archive_asset_calls_export(monkeypatch):
    calls = []
    monkeypatch.setattr(
        dagster_defs,
        "export_events_to_iceberg",
        lambda: calls.append(1) or 7,
    )
    context = _StubContext()
    result = iceberg_archive.fn(context)
    assert result == {"events_written": 7}
    assert calls == [1]
    assert context.metadata["events_written"] == 7


# --- GET /stats/daily ---------------------------------------------------------

def _seed_daily_counts(*rows):
    db = TestingSession()
    try:
        for day, event_type, count in rows:
            db.add(
                DailyEventCount(day=day, event_type=event_type, event_count=count)
            )
        db.commit()
    finally:
        db.close()


def test_get_daily_counts_newest_first(client):
    today = date.today()
    _seed_daily_counts(
        (today - timedelta(days=2), "page_view", 4),
        (today - timedelta(days=1), "page_view", 7),
        (today - timedelta(days=1), "click", 3),
        (today, "page_view", 1),
    )
    response = client.get("/stats/daily")
    assert response.status_code == 200
    body = response.json()
    assert body["days"] == 30
    assert body["counts"] == [
        {"day": today.isoformat(), "event_type": "page_view", "event_count": 1},
        {
            "day": (today - timedelta(days=1)).isoformat(),
            "event_type": "click",
            "event_count": 3,
        },
        {
            "day": (today - timedelta(days=1)).isoformat(),
            "event_type": "page_view",
            "event_count": 7,
        },
        {
            "day": (today - timedelta(days=2)).isoformat(),
            "event_type": "page_view",
            "event_count": 4,
        },
    ]


def test_get_daily_counts_filters_by_type_and_days(client):
    today = date.today()
    _seed_daily_counts(
        (today - timedelta(days=40), "page_view", 9),
        (today - timedelta(days=1), "page_view", 7),
        (today - timedelta(days=1), "click", 3),
    )
    response = client.get("/stats/daily?days=7&event_type=click")
    assert response.status_code == 200
    body = response.json()
    assert body["days"] == 7
    assert body["counts"] == [
        {
            "day": (today - timedelta(days=1)).isoformat(),
            "event_type": "click",
            "event_count": 3,
        },
    ]


def test_get_daily_counts_empty(client):
    response = client.get("/stats/daily")
    assert response.status_code == 200
    assert response.json() == {"days": 30, "counts": []}
