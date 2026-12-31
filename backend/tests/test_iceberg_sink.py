"""Tests for the Apache Iceberg sink (app.iceberg_sink) and the Postgres
export job (app.iceberg_export).

Everything here runs against a throwaway warehouse directory under
``tmp_path``: the SQL catalog is SQLite and the data files are local
Parquet, so no Docker, Kafka, or Postgres is needed.
"""

from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.db import Base
from app.iceberg_export import export_events_to_iceberg
from app.iceberg_sink import (
    IcebergSink,
    event_to_record,
)
from app.models import Event

DAY_ONE = datetime(2026, 12, 27, 10, 30, tzinfo=timezone.utc)
DAY_TWO = datetime(2026, 12, 28, 9, 15, tzinfo=timezone.utc)


def make_event(**overrides):
    event = {
        "id": 1,
        "event_type": "page_view",
        "source": "web",
        "payload": {"page": "/pricing"},
        "schema_version": 1,
        "received_at": DAY_ONE,
    }
    event.update(overrides)
    return event


@pytest.fixture
def sink(tmp_path):
    return IcebergSink(warehouse_path=tmp_path / "warehouse")


def test_table_created_with_schema_and_partitions(sink, tmp_path):
    table = sink.ensure_table()
    assert sink.table_identifier == "analytics.events"
    assert table.location().startswith(f"file://{tmp_path}")

    schema = table.schema()
    assert [field.name for field in schema.fields] == [
        "id",
        "event_type",
        "source",
        "payload",
        "schema_version",
        "received_at",
    ]
    assert schema.find_field("event_type").required
    assert not schema.find_field("payload").required

    spec = table.spec()
    assert [(f.name, f.source_id, type(f.transform).__name__) for f in spec.fields] == [
        ("received_day", 6, "DayTransform"),
        ("event_type", 2, "IdentityTransform"),
    ]


def test_ensure_table_is_idempotent(sink):
    first = sink.ensure_table()
    second = IcebergSink(
        warehouse_path=sink.warehouse_path,
        namespace=sink.namespace,
        table_name=sink.table_name,
    ).ensure_table()
    assert first.location() == second.location()
    assert sink.count() == 0


def test_append_and_read_round_trip(sink):
    written = sink.append_events(
        [
            make_event(id=1),
            make_event(
                id=2,
                event_type="purchase",
                payload={"order_id": "o1", "amount": 9.5, "currency": "USD"},
                received_at=DAY_TWO,
            ),
            make_event(id=3, event_type="click", payload={"element": "signup-btn"}),
        ]
    )
    assert written == 3
    assert sink.count() == 3

    events = sink.read_events()
    assert [event["id"] for event in events] == [1, 3, 2]
    assert events[0]["payload"] == {"page": "/pricing"}
    assert events[1]["payload"] == {"element": "signup-btn"}
    assert events[2]["payload"] == {
        "order_id": "o1",
        "amount": 9.5,
        "currency": "USD",
    }
    assert events[0]["received_at"] == DAY_ONE
    assert events[2]["received_at"] == DAY_TWO
    assert events[2]["schema_version"] == 1


def test_append_twice_accumulates(sink):
    sink.append_events([make_event(id=1)])
    sink.append_events([make_event(id=2, event_type="signup")])
    assert sink.count() == 2
    # One snapshot per append: the table keeps its history.
    assert len(list(sink.ensure_table().snapshots())) == 2


def test_empty_append_writes_nothing(sink):
    assert sink.append_events([]) == 0
    assert sink.count() == 0
    assert list(sink.ensure_table().snapshots()) == []


def test_data_files_land_in_day_partitions(sink, tmp_path):
    sink.append_events(
        [make_event(id=1), make_event(id=2, received_at=DAY_TWO)]
    )
    data_files = sorted(
        str(path.relative_to(tmp_path / "warehouse"))
        for path in (tmp_path / "warehouse").rglob("*.parquet")
    )
    assert data_files, "expected Parquet data files in the warehouse"
    assert any("received_day=2026-12-27" in path for path in data_files)
    assert any("received_day=2026-12-28" in path for path in data_files)


def test_event_to_record_serializes_payload_and_defaults_timestamp():
    record = event_to_record(
        {"event_type": "click", "payload": {"b": 2, "a": 1}, "source": "web"}
    )
    assert record["payload"] == '{"a": 1, "b": 2}'
    assert record["id"] is None
    assert record["schema_version"] == 1
    # No received_at given: defaults to roughly now, in UTC.
    assert record["received_at"].tzinfo is not None
    assert (datetime.now(timezone.utc) - record["received_at"]).total_seconds() < 60


def test_event_to_record_keeps_null_payload():
    record = event_to_record({"event_type": "page_view", "received_at": DAY_ONE})
    assert record["payload"] is None
    assert record["source"] is None


def test_export_reads_postgres_rows_into_iceberg(sink, tmp_path):
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    session = factory()
    session.add_all(
        [
            Event(
                event_type="page_view",
                source="web",
                payload={"page": "/pricing"},
                schema_version=1,
                received_at=DAY_ONE,
            ),
            Event(
                event_type="purchase",
                source="web",
                payload={"order_id": "o1", "amount": 9.5, "currency": "USD"},
                schema_version=1,
                received_at=DAY_TWO,
            ),
        ]
    )
    session.commit()
    session.close()

    written = export_events_to_iceberg(session_factory=factory, sink=sink)
    assert written == 2
    events = sink.read_events()
    assert [event["event_type"] for event in events] == ["page_view", "purchase"]
    assert events[0]["payload"] == {"page": "/pricing"}
    assert events[1]["payload"] == {
        "order_id": "o1",
        "amount": 9.5,
        "currency": "USD",
    }
    # Postgres ids survive the export, so the archive stays joinable.
    assert [event["id"] for event in events] == [1, 2]


def test_export_with_no_stored_events_writes_nothing(sink):
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    assert export_events_to_iceberg(session_factory=factory, sink=sink) == 0
    assert sink.count() == 0
