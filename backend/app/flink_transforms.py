"""Pure helpers for the Apache Flink stream-processing job.

These functions have no Flink dependency, so they are unit-tested without
a JVM: the job module (app.flink_job) wires them into the PyFlink
pipeline, and tests/test_flink_job.py covers the wiring with stubbed
PyFlink modules.
"""

import json
from datetime import datetime, timezone

# Upsert for one windowed count row. The (window_start, event_type) pair
# is the primary key of flink_event_counts, so a replayed window (a job
# restart re-reads the topic from its earliest offset, or a checkpoint
# restore re-emits a window) overwrites the same row instead of
# duplicating it.
FLINK_UPSERT_SQL = """\
INSERT INTO flink_event_counts (window_start, window_end, event_type, event_count)
VALUES (?, ?, ?, ?)
ON CONFLICT (window_start, event_type) DO UPDATE
SET event_count = EXCLUDED.event_count, window_end = EXCLUDED.window_end\
"""


def extract_event_type(raw: str | bytes) -> str | None:
    """Return the event_type of one Kafka record value, or None when the
    record is not a JSON object with a string event_type.

    The Flink job filters None out: a poison record must not fail the
    window or poison the counts. Malformed records are the consumer's
    dead-letter topic's job to surface (see app.kafka_consumer); the
    Flink job only counts well-formed events.
    """
    if isinstance(raw, bytes):
        text = raw.decode("utf-8", errors="replace")
    elif isinstance(raw, str):
        text = raw
    else:
        return None
    try:
        message = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(message, dict):
        return None
    event_type = message.get("event_type")
    return event_type if isinstance(event_type, str) else None


def epoch_ms_to_naive_utc(epoch_ms: int) -> datetime:
    """Epoch milliseconds as a naive UTC datetime.

    Flink's SQL_TIMESTAMP type is timezone-naive, and the window bounds
    are epoch-derived, so the rows the JDBC sink writes carry naive UTC
    datetimes; the flink_event_counts columns are plain TIMESTAMP for
    the same reason.
    """
    return datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc).replace(tzinfo=None)


def window_bounds(
    window_start_ms: int, window_seconds: int
) -> tuple[datetime, datetime]:
    """Naive-UTC start/end datetimes for the tumbling window containing
    the instant `window_start_ms` (epoch milliseconds).

    The start is floored to the window boundary, so an event time inside
    a window maps to that window; a window start passed in already
    aligned (as Flink's context.window().start is) is unchanged.
    """
    window_ms = window_seconds * 1000
    aligned_ms = (window_start_ms // window_ms) * window_ms
    start = epoch_ms_to_naive_utc(aligned_ms)
    end = epoch_ms_to_naive_utc(aligned_ms + window_ms)
    return start, end


def window_row(
    window_start_ms: int, window_end_ms: int, event_type: str, count: int
) -> tuple[datetime, datetime, str, int]:
    """One JDBC sink row: (window_start, window_end, event_type, count)."""
    return (
        epoch_ms_to_naive_utc(window_start_ms),
        epoch_ms_to_naive_utc(window_end_ms),
        event_type,
        count,
    )
