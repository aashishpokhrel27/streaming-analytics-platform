"""Unit tests for the Kafka readiness wait pattern.

The integration tests wait for a log line before declaring the Kafka
container ready, so the pattern has to match the line KRaft-mode Kafka
actually logs. A pattern matching only the old Zookeeper-era line makes
all four integration tests error at setup even though the broker is up
(CI runs 51625777250, 51815654034). These tests pin the pattern against
the real KRaft log line without needing a Docker daemon.
"""

import re

from test_integration import KAFKA_READY_PATTERN


def test_pattern_matches_kraft_ready_line() -> None:
    line = "[KafkaRaftServer nodeId=1] Kafka Server started"
    assert re.search(KAFKA_READY_PATTERN, line)


def test_pattern_matches_ready_line_with_log_prefix() -> None:
    # Container logs carry a timestamp and stream prefix before the message.
    line = "[2026-12-25 10:00:00,000] INFO [KafkaRaftServer nodeId=1] Kafka Server started"
    assert re.search(KAFKA_READY_PATTERN, line)


def test_pattern_rejects_lines_before_the_broker_is_ready() -> None:
    for line in (
        "[KafkaRaftServer nodeId=1] Starting...",
        "[KafkaRaftServer nodeId=1] Loading logs",
        "INFO [SocketServer brokerId=1] Started data-plane request processor",
    ):
        assert not re.search(KAFKA_READY_PATTERN, line)
