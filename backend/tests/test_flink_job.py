"""Tests for the Apache Flink stream-processing job.

The job itself needs a JVM and a Flink cluster, so the pipeline wiring
is tested with stubbed PyFlink modules (installed in sys.modules before
app.flink_job is imported), the pure helpers in app.flink_transforms are
tested directly, and the API endpoint is tested against SQLite like the
other /stats endpoints.
"""

import sys
import types
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.db import Base, get_db
from app.flink_transforms import (
    FLINK_UPSERT_SQL,
    epoch_ms_to_naive_utc,
    extract_event_type,
    window_bounds,
    window_row,
)
from app.main import app
from app.models import FlinkEventCount

# --- Stub PyFlink -----------------------------------------------------------
# Installed before app.flink_job is imported. The stubs record the calls
# build_job makes, so the wiring can be asserted without a JVM.

STUB_STATE: dict = {}


class _StubBuilder:
    """Fluent Java-style builder: every setter records and returns self."""

    def __init__(self, store_key: str):
        self._store_key = store_key

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)

        def _setter(*args, **kwargs):
            STUB_STATE.setdefault(self._store_key, {})[name] = (args, kwargs)
            return self

        return _setter

    def build(self):
        STUB_STATE.setdefault(self._store_key, {})["build"] = True
        return self


class _StubRow:
    """Stands in for pyflink.common.Row: keeps the fields it was built with."""

    def __init__(self, *fields):
        self.fields = fields


class _StubTypes:
    @staticmethod
    def STRING():
        return "STRING"

    @staticmethod
    def LONG():
        return "LONG"

    @staticmethod
    def SQL_TIMESTAMP():
        return "SQL_TIMESTAMP"

    @staticmethod
    def ROW(field_types):
        return ("ROW", list(field_types))


class _StubTime:
    @staticmethod
    def seconds(n):
        return ("seconds", n)


class _StubStream:
    """DataStream/KeyedStream/WindowedStream stand-in: records every
    transformation and returns self so the chain keeps working."""

    def __init__(self):
        self.calls = []

    def _record(self, method, args, kwargs):
        self.calls.append((method, args, kwargs))
        return self

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)

        def _method(*args, **kwargs):
            return self._record(name, args, kwargs)

        return _method


class _StubEnv:
    def __init__(self):
        self.calls = []
        self.stream = _StubStream()

    def enable_checkpointing(self, interval):
        self.calls.append(("enable_checkpointing", interval))
        return self

    def from_source(self, source, watermark_strategy, source_name, type_info=None):
        self.calls.append(("from_source", source, watermark_strategy, source_name))
        return self.stream


class _StubKafkaSource:
    @staticmethod
    def builder():
        return _StubBuilder("kafka_source")


class _StubKafkaOffsetsInitializer:
    @staticmethod
    def earliest():
        return "earliest"


class _StubJdbcConnectionOptions:
    class JdbcConnectionOptionsBuilder(_StubBuilder):
        def __init__(self):
            super().__init__("jdbc_connection")


class _StubJdbcExecutionOptions:
    @staticmethod
    def builder():
        return _StubBuilder("jdbc_execution")

    @staticmethod
    def defaults():
        return "jdbc-execution-defaults"


class _StubJdbcSink:
    @staticmethod
    def sink(sql, type_info, connection_options, execution_options=None):
        STUB_STATE["jdbc_sink"] = {
            "sql": sql,
            "type_info": type_info,
            "connection_options": connection_options,
            "execution_options": execution_options,
        }
        return "jdbc-sink"


class _StubTumblingProcessingTimeWindows:
    @staticmethod
    def of(size, offset=None):
        return ("tumbling-processing-time", size)


def _module(name, **attrs):
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    sys.modules[name] = module
    return module


_module("pyflink")
_module("pyflink.common", Row=_StubRow, Time=_StubTime, Types=_StubTypes)
_module(
    "pyflink.common.serialization",
    SimpleStringSchema=type("SimpleStringSchema", (), {}),
)
_module(
    "pyflink.common.watermark_strategy",
    WatermarkStrategy=type(
        "WatermarkStrategy",
        (),
        {"no_watermarks": staticmethod(lambda: "no-watermarks")},
    ),
)
_module("pyflink.datastream", StreamExecutionEnvironment=_StubEnv)
_module("pyflink.datastream.connectors")
_module(
    "pyflink.datastream.connectors.kafka",
    KafkaSource=_StubKafkaSource,
    KafkaOffsetsInitializer=_StubKafkaOffsetsInitializer,
)
_module(
    "pyflink.datastream.connectors.jdbc",
    JdbcSink=_StubJdbcSink,
    JdbcConnectionOptions=_StubJdbcConnectionOptions,
    JdbcExecutionOptions=_StubJdbcExecutionOptions,
)
_module(
    "pyflink.datastream.functions",
    AggregateFunction=object,
    ProcessWindowFunction=object,
)
_module(
    "pyflink.datastream.window",
    TumblingProcessingTimeWindows=_StubTumblingProcessingTimeWindows,
)

# Imported only after the stubs are in place.
from app import flink_job  # noqa: E402
from app.config import settings  # noqa: E402


@pytest.fixture(autouse=True)
def _clear_stub_state():
    STUB_STATE.clear()
    yield
    STUB_STATE.clear()


# --- Pure helpers -----------------------------------------------------------


def test_extract_event_type_valid():
    raw = (
        '{"event_type": "page_view", "source": "web", '
        '"payload": {"page": "/pricing"}}'
    )
    assert extract_event_type(raw) == "page_view"


def test_extract_event_type_bytes():
    raw = b'{"event_type": "click", "payload": {"element": "signup"}}'
    assert extract_event_type(raw) == "click"


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        "[1, 2]",
        '{"source": "web"}',
        '{"event_type": 42}',
        '{"event_type": null}',
        "",
        123,
        None,
    ],
)
def test_extract_event_type_invalid(raw):
    assert extract_event_type(raw) is None


def test_window_bounds():
    # 2026-12-30 10:00:30 UTC falls in the 10:00:00-10:01:00 window.
    start_ms = int(datetime(2026, 12, 30, 10, 0, 30, tzinfo=timezone.utc).timestamp() * 1000)
    start, end = window_bounds(start_ms, 60)
    assert start == datetime(2026, 12, 30, 10, 0, 0)
    assert end == datetime(2026, 12, 30, 10, 1, 0)
    assert start.tzinfo is None and end.tzinfo is None


def test_epoch_ms_to_naive_utc():
    epoch_ms = int(datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    assert epoch_ms_to_naive_utc(epoch_ms) == datetime(2026, 12, 30, 10, 0, 0)


def test_window_row():
    start_ms = int(datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    end_ms = start_ms + 60_000
    row = window_row(start_ms, end_ms, "purchase", 7)
    assert row == (
        datetime(2026, 12, 30, 10, 0, 0),
        datetime(2026, 12, 30, 10, 1, 0),
        "purchase",
        7,
    )


def test_upsert_sql():
    assert "INSERT INTO flink_event_counts" in FLINK_UPSERT_SQL
    assert "VALUES (?, ?, ?, ?)" in FLINK_UPSERT_SQL
    assert "ON CONFLICT (window_start, event_type) DO UPDATE" in FLINK_UPSERT_SQL


# --- Aggregation functions --------------------------------------------------


def test_count_aggregate():
    agg = flink_job.CountAggregate()
    acc = agg.create_accumulator()
    assert acc == 0
    acc = agg.add("page_view", acc)
    acc = agg.add("page_view", acc)
    assert agg.get_result(acc) == 2
    assert agg.merge(2, 3) == 5


class _FakeWindow:
    def __init__(self, start, end):
        self.start = start
        self.end = end


class _FakeContext:
    def __init__(self, window):
        self._window = window

    def window(self):
        return self._window


def test_window_result_process():
    start_ms = int(datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    context = _FakeContext(_FakeWindow(start_ms, start_ms + 60_000))
    rows = list(flink_job.WindowResult().process("click", context, [4]))
    assert len(rows) == 1
    assert rows[0].fields == (
        datetime(2026, 12, 30, 10, 0, 0),
        datetime(2026, 12, 30, 10, 1, 0),
        "click",
        4,
    )


# --- Pipeline wiring (stubbed PyFlink) --------------------------------------


def test_build_job_wiring():
    env = _StubEnv()
    flink_job.build_job(env)

    # Checkpointing is enabled from settings.
    assert ("enable_checkpointing", settings.flink_checkpoint_interval_ms) in env.calls

    # The Kafka source reads the events topic from the earliest offset,
    # with the Flink consumer group and the configured bootstrap servers.
    kafka = STUB_STATE["kafka_source"]
    assert kafka["set_topics"][0] == (settings.kafka_topic,)
    assert kafka["set_group_id"][0] == (settings.flink_kafka_group_id,)
    assert kafka["set_bootstrap_servers"][0] == (settings.kafka_bootstrap_servers,)
    assert kafka["set_starting_offsets"][0] == ("earliest",)
    assert kafka["build"] is True
    from_source_calls = [c for c in env.calls if c[0] == "from_source"]
    assert len(from_source_calls) == 1
    _, _, watermark, source_name = from_source_calls[0]
    assert watermark == "no-watermarks"
    assert source_name == "events-kafka-source"

    # The stream is mapped to event types, bad records filtered out,
    # keyed by type, windowed in tumbling processing-time windows of the
    # configured size, aggregated, and sunk to JDBC.
    methods = [call[0] for call in env.stream.calls]
    assert methods == ["map", "filter", "key_by", "window", "aggregate", "add_sink"]

    map_fn = next(c[1][0] for c in env.stream.calls if c[0] == "map")
    assert map_fn('{"event_type": "signup"}') == "signup"
    assert map_fn("garbage") is None

    filter_fn = next(c[1][0] for c in env.stream.calls if c[0] == "filter")
    assert filter_fn("page_view") is True
    assert filter_fn(None) is False

    window_call = next(c for c in env.stream.calls if c[0] == "window")
    assert window_call[1][0] == (
        "tumbling-processing-time",
        ("seconds", settings.flink_window_seconds),
    )

    aggregate_call = next(c for c in env.stream.calls if c[0] == "aggregate")
    assert isinstance(aggregate_call[1][0], flink_job.CountAggregate)
    assert isinstance(aggregate_call[1][1], flink_job.WindowResult)
    assert aggregate_call[2].get("accumulator_type") == "LONG"
    assert aggregate_call[2].get("output_type") == (
        "ROW",
        ["SQL_TIMESTAMP", "SQL_TIMESTAMP", "STRING", "LONG"],
    )

    sink_call = next(c for c in env.stream.calls if c[0] == "add_sink")
    assert sink_call[1][0] == "jdbc-sink"

    jdbc = STUB_STATE["jdbc_sink"]
    assert jdbc["sql"] == FLINK_UPSERT_SQL
    assert jdbc["type_info"] == ("ROW", ["SQL_TIMESTAMP", "SQL_TIMESTAMP", "STRING", "LONG"])
    assert STUB_STATE["jdbc_connection"]["with_url"][0] == (settings.flink_jdbc_url,)
    assert STUB_STATE["jdbc_connection"]["with_driver_name"][0] == (
        "org.postgresql.Driver",
    )
    assert STUB_STATE["jdbc_connection"]["with_user_name"][0] == (
        settings.flink_jdbc_user,
    )
    assert STUB_STATE["jdbc_connection"]["with_password"][0] == (
        settings.flink_jdbc_password,
    )
    assert STUB_STATE["jdbc_execution"]["with_batch_size"][0] == (100,)
    assert STUB_STATE["jdbc_execution"]["with_max_retries"][0] == (3,)


# --- API endpoint -----------------------------------------------------------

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


def _seed_flink_counts(*rows):
    db = TestingSession()
    try:
        for window_start, window_end, event_type, count in rows:
            db.add(
                FlinkEventCount(
                    window_start=window_start,
                    window_end=window_end,
                    event_type=event_type,
                    event_count=count,
                )
            )
        db.commit()
    finally:
        db.close()


def test_flink_counts_endpoint(client):
    # Window starts relative to now, so the test holds on any run date.
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    first = now - timedelta(minutes=10)
    second = now - timedelta(minutes=5)
    _seed_flink_counts(
        (
            first,
            first + timedelta(minutes=1),
            "page_view",
            12,
        ),
        (
            first,
            first + timedelta(minutes=1),
            "click",
            5,
        ),
        (
            second,
            second + timedelta(minutes=1),
            "page_view",
            3,
        ),
    )
    response = client.get("/stats/flink?window_minutes=1440")
    assert response.status_code == 200
    body = response.json()
    assert body["window_minutes"] == 1440
    assert len(body["counts"]) == 3
    # Newest window first, then event type.
    assert body["counts"][0]["event_type"] == "page_view"
    assert body["counts"][0]["event_count"] == 3
    assert body["counts"][1]["event_type"] == "click"
    assert body["counts"][1]["event_count"] == 5

    response = client.get("/stats/flink?window_minutes=1440&event_type=click")
    assert [row["event_type"] for row in response.json()["counts"]] == ["click"]


def test_flink_counts_endpoint_empty(client):
    response = client.get("/stats/flink")
    assert response.status_code == 200
    assert response.json() == {"window_minutes": 60, "counts": []}


def test_flink_event_count_primary_key():
    db = TestingSession()
    try:
        db.add(
            FlinkEventCount(
                window_start=datetime(2026, 12, 30, 10, 0, 0),
                window_end=datetime(2026, 12, 30, 10, 1, 0),
                event_type="page_view",
                event_count=1,
            )
        )
        db.commit()
        db.add(
            FlinkEventCount(
                window_start=datetime(2026, 12, 30, 10, 0, 0),
                window_end=datetime(2026, 12, 30, 10, 1, 0),
                event_type="page_view",
                event_count=9,
            )
        )
        with pytest.raises(IntegrityError):
            db.commit()
    finally:
        db.rollback()
        db.close()
