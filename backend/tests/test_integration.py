"""End-to-end integration tests: the real stack, not fakes.

These tests boot real Postgres 16 and Kafka (apache/kafka:3.8.0, KRaft)
containers with testcontainers, POST events through the FastAPI app, run
the real consumer, and read the results back through the query API.
They need a Docker daemon, so they skip cleanly on machines without one
(this VM has none); CI runs them on every pull request.

Run just these tests:  pytest tests/test_integration.py
Skip them locally:     pytest tests -m "not integration"

The tests in this module share one stack and build on each other's
state, so they run in file order: the pipeline test stores three events,
the rejection test proves a bad POST never reached the topic, and the
dead-letter test sends two bad messages straight to Kafka.
"""

import json
import logging
import threading

import docker
import pytest
from _pytest.monkeypatch import MonkeyPatch
from fastapi.testclient import TestClient
from kafka import KafkaConsumer, KafkaProducer
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy
from testcontainers.postgres import PostgresContainer

from app.db import Base, get_db
from app.models import Event

POSTGRES_IMAGE = "postgres:16"
KAFKA_IMAGE = "apache/kafka:3.8.0"
# Log line the broker prints once it is ready to accept clients. KRaft-mode
# Kafka logs "[KafkaRaftServer nodeId=1] Kafka Server started"; the
# Zookeeper-era "[KafkaServer id=1] started" line never appears, so waiting
# for it times out after 180s even though the broker is up (CI runs
# 51625777250 and 51815654034: 71 passed, 4 errors, all 4 integration
# tests failing at setup on the wait).
KAFKA_READY_PATTERN = r".*Kafka Server started.*"
# The broker advertises this address to clients, so the host port must be
# known before the container starts; bind it fixed (Compose does the same
# with 9092:9092). Nothing else listens on 9092 on a CI runner.
KAFKA_HOST_PORT = 9092
# Same cluster id as docker-compose.yml.
KAFKA_CLUSTER_ID = "MkU3OEVBNTcwNTJENDM2Qk"


def _docker_available() -> bool:
    """True when a Docker daemon answers; False on machines without one."""
    try:
        docker.from_env().ping()
        return True
    except Exception:
        return False


pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not _docker_available(),
        reason="Docker daemon not available; integration tests need real containers",
    ),
]


class KafkaContainer(DockerContainer):
    """apache/kafka in KRaft mode, configured like docker-compose.yml.

    testcontainers' own KafkaContainer only supports the Confluent image
    (its start script sources /etc/confluent/docker/*), so this wraps a
    plain DockerContainer with the same environment Compose uses.
    """

    def __init__(self, image: str = KAFKA_IMAGE) -> None:
        super().__init__(image)
        self.with_exposed_ports(9092)
        self.with_bind_ports(9092, KAFKA_HOST_PORT)
        self.with_env("KAFKA_NODE_ID", "1")
        self.with_env("KAFKA_PROCESS_ROLES", "broker,controller")
        self.with_env("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093")
        self.with_env(
            "KAFKA_ADVERTISED_LISTENERS", f"PLAINTEXT://localhost:{KAFKA_HOST_PORT}"
        )
        self.with_env(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        )
        self.with_env("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
        self.with_env("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        self.with_env("CLUSTER_ID", KAFKA_CLUSTER_ID)
        self.with_env("KAFKA_NUM_PARTITIONS", "3")
        self.with_env("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
        # Single-node cluster: the internal __consumer_offsets topic (and
        # __transaction_state) default to replication factor 3, which one
        # broker can never satisfy, so the group coordinator never becomes
        # available and consumers hang on FindCoordinator with
        # COORDINATOR_NOT_AVAILABLE (8,334 such responses in CI run
        # 51977899008 before this was set). 1 is correct here; raise it
        # if the cluster ever grows past one broker.
        self.with_env("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        self.with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")

    def get_bootstrap_server(self) -> str:
        return f"localhost:{KAFKA_HOST_PORT}"

    def start(self, timeout: int = 180) -> "KafkaContainer":
        super().start()
        LogMessageWaitStrategy(KAFKA_READY_PATTERN).with_startup_timeout(
            timeout
        ).wait_until_ready(self)
        return self


@pytest.fixture(scope="module")
def stack():
    """Start Postgres + Kafka once for the module, then stop them.

    kafka-python logs its consumer activity (group join, assignment,
    fetches) at DEBUG/INFO under the ``kafka`` loggers, which default to
    WARNING and would otherwise be invisible when a consumer stalls, so
    turn them up here: on a failure the captured log shows what the
    consumer was actually doing instead of nothing. (Plain logging, not
    the ``caplog`` fixture, which is function-scoped and cannot be used
    in a module-scoped fixture.)
    """
    kafka_logger = logging.getLogger("kafka")
    kafka_logger.setLevel(logging.DEBUG)
    postgres = PostgresContainer(
        POSTGRES_IMAGE,
        username="streaming",
        password="streaming",
        dbname="streaming",
        driver="psycopg",
    )
    kafka = KafkaContainer()
    postgres.start()
    kafka.start()
    yield {
        "postgres_url": postgres.get_connection_url(),
        "kafka_bootstrap": kafka.get_bootstrap_server(),
    }
    kafka.stop()
    postgres.stop()
    kafka_logger.setLevel(logging.WARNING)


@pytest.fixture(scope="module")
def app_stack(stack):
    """Point the app at the containers and hand back a test client.

    The app reads its settings and builds its engine at import time, so
    the container addresses are patched in after the fact: settings fields
    are mutated (the producer and consumer read them per call), the
    engine/session bindings are rebound, and the query API's `get_db`
    dependency is overridden with a session factory for the container
    database. Everything is restored when the module finishes.
    """
    import app.db as db_module
    import app.kafka_consumer as kafka_consumer
    import app.kafka_producer as kafka_producer
    import app.main as main_module
    from app.config import settings
    from app.main import app

    patch = MonkeyPatch()
    engine = create_engine(stack["postgres_url"], pool_pre_ping=True)
    Base.metadata.create_all(bind=engine)
    TestingSession = sessionmaker(bind=engine)

    patch.setattr(settings, "database_url", stack["postgres_url"])
    patch.setattr(settings, "kafka_bootstrap_servers", stack["kafka_bootstrap"])
    patch.setattr(db_module, "engine", engine)
    patch.setattr(db_module, "SessionLocal", TestingSession)
    patch.setattr(main_module, "engine", engine)
    patch.setattr(kafka_consumer, "SessionLocal", TestingSession)
    # Drop any producer created by an earlier test module, so the next
    # publish connects to this broker instead of localhost:9092.
    kafka_producer.close_producer()

    def override_get_db():
        db = TestingSession()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = override_get_db
    with TestClient(app) as client:
        yield {
            "client": client,
            "session": TestingSession,
            "bootstrap": stack["kafka_bootstrap"],
        }
    app.dependency_overrides.clear()
    kafka_producer.close_producer()
    engine.dispose()
    patch.undo()


def _consume(stop_after: int, timeout: int = 90) -> int:
    """Run the real consumer until `stop_after` records are handled.

    The consumer blocks on the topic, so it runs in a thread; the test
    fails instead of hanging forever if the records never arrive.
    """
    from app.kafka_consumer import consume_events

    outcome: dict = {}

    def _run() -> None:
        try:
            outcome["stored"] = consume_events(stop_after=stop_after)
        except Exception as exc:  # noqa: BLE001 - re-raised in the test thread
            outcome["error"] = exc

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    thread.join(timeout=timeout)
    assert not thread.is_alive(), (
        f"consumer did not handle {stop_after} record(s) within {timeout}s"
    )
    if "error" in outcome:
        raise outcome["error"]
    return outcome["stored"]


def _read_topic(bootstrap: str, topic: str, group: str, timeout_ms: int = 8000) -> list:
    """Read every message on a topic with a fresh consumer group."""
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[bootstrap],
        group_id=group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=timeout_ms,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    messages = [record.value for record in consumer]
    consumer.close()
    return messages


def test_health_against_real_database(app_stack):
    response = app_stack["client"].get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_full_pipeline_post_to_kafka_to_postgres(app_stack):
    """POST -> Kafka -> consumer -> Postgres -> query API and stats."""
    client = app_stack["client"]
    events = [
        {"event_type": "page_view", "source": "web", "payload": {"page": "/pricing"}},
        {"event_type": "click", "source": "web", "payload": {"element": "signup-btn"}},
        {
            "event_type": "purchase",
            "source": "web",
            "payload": {"order_id": "ord-1", "amount": 49.99},
        },
    ]
    for event in events:
        response = client.post("/events", json=event)
        assert response.status_code == 202, response.text

    assert _consume(stop_after=3) == 3

    response = client.get("/events")
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 3
    # Newest first by (received_at, id) is the ordering the API
    # guarantees. It is not the publish order: the producer keys by
    # event_type, so page_view and purchase land on partition 2 while
    # click lands on partition 0, and the consumer stores partitions in
    # fetch order. Assert the ordering contract and the contents, not
    # the order the events happened to be published in.
    keys = [(event["received_at"], event["id"]) for event in body["events"]]
    assert keys == sorted(keys, reverse=True)
    assert {event["event_type"] for event in body["events"]} == {
        "page_view",
        "click",
        "purchase",
    }
    by_type = {event["event_type"]: event for event in body["events"]}
    assert by_type["purchase"]["payload"] == {
        "order_id": "ord-1",
        "amount": 49.99,
        # Validation fills in the default currency (see the schemas docs).
        "currency": "USD",
    }
    assert by_type["purchase"]["schema_version"] == 1

    response = client.get("/stats/by-type")
    assert response.status_code == 200
    assert response.json() == {
        "total": 3,
        "by_type": [
            {"event_type": "click", "count": 1},
            {"event_type": "page_view", "count": 1},
            {"event_type": "purchase", "count": 1},
        ],
    }

    response = client.get("/stats/throughput?window_minutes=60&bucket_seconds=3600")
    assert response.status_code == 200
    buckets = response.json()["buckets"]
    assert sum(bucket["count"] for bucket in buckets) == 3

    db = app_stack["session"]()
    try:
        rows = db.execute(select(Event)).scalars().all()
        assert len(rows) == 3
    finally:
        db.close()


def test_invalid_post_never_reaches_kafka(app_stack):
    """A payload that fails validation is rejected with 422 and is never
    published: a fresh consumer group reading the topic from the start
    still sees only the three valid events from the pipeline test."""
    client = app_stack["client"]
    response = client.post(
        "/events",
        json={"event_type": "purchase", "source": "web", "payload": {"amount": -5}},
    )
    assert response.status_code == 422

    messages = _read_topic(app_stack["bootstrap"], "events", "integration-count")
    assert len(messages) == 3
    assert {message["event_type"] for message in messages} == {
        "page_view",
        "click",
        "purchase",
    }


def test_bad_message_goes_to_dead_letter_topic(app_stack):
    """A producer writing straight to Kafka bypasses API validation, so
    the consumer dead-letters the bad payloads and the envelope shows up
    on events.dlq with the original message and the error."""
    bootstrap = app_stack["bootstrap"]
    producer = KafkaProducer(
        bootstrap_servers=[bootstrap],
        value_serializer=lambda v: (
            v if isinstance(v, bytes) else json.dumps(v).encode("utf-8")
        ),
    )
    try:
        producer.send(
            "events",
            value={
                "event_type": "purchase",
                "source": "web",
                "payload": {"amount": -5},
                "schema_version": 1,
            },
        ).get(timeout=10)
        producer.send("events", value=b"this is not json").get(timeout=10)
        producer.flush()
    finally:
        producer.close()

    assert _consume(stop_after=2) == 0

    envelopes = _read_topic(bootstrap, "events.dlq", "integration-dlq")
    assert len(envelopes) == 2
    by_error = {envelope["error_type"]: envelope for envelope in envelopes}
    assert set(by_error) == {"ValidationError", "DeserializationError"}

    validation = by_error["ValidationError"]
    assert validation["original_message"]["event_type"] == "purchase"
    assert validation["original_message"]["payload"] == {"amount": -5}
    assert validation["source_topic"] == "events"
    assert validation["attempts"] == 0
    assert validation["failed_at"]

    malformed = by_error["DeserializationError"]
    assert malformed["original_message"] == "this is not json"
    assert malformed["attempts"] == 0

    # Nothing bad was stored: the query API still sees only the three
    # valid events from the pipeline test.
    response = app_stack["client"].get("/events")
    assert response.json()["total"] == 3
