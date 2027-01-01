"""Database models."""

from sqlalchemy import Column, Date, DateTime, Integer, String, func
from sqlalchemy.types import JSON

from .db import Base


class Event(Base):
    """One ingested event, as stored after being consumed from Kafka."""

    __tablename__ = "events"

    id = Column(Integer, primary_key=True, index=True)
    event_type = Column(String(128), nullable=False, index=True)
    source = Column(String(128), nullable=False, default="api")
    payload = Column(JSON, nullable=True)
    # Which version of the event type's registered schema the payload was
    # validated against (1 when the type has no registered schema, or the
    # payload predates schema validation).
    schema_version = Column(Integer, nullable=False, default=1)
    received_at = Column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    def __repr__(self) -> str:
        return f"<Event id={self.id} event_type={self.event_type!r} source={self.source!r}>"


class FlinkEventCount(Base):
    """One row of the Apache Flink job's output: how many events of one
    type fell in one processing-time window.

    Written by the Flink job's JDBC sink (app.flink_job), read by
    GET /stats/flink. The primary key is (window_start, event_type), so
    the sink's ON CONFLICT upsert overwrites a replayed window instead
    of duplicating it. Window bounds are naive UTC datetimes: Flink's
    SQL_TIMESTAMP carries no timezone, and the bounds are epoch-derived
    (see app.flink_transforms.epoch_ms_to_naive_utc).
    """

    __tablename__ = "flink_event_counts"

    window_start = Column(DateTime, primary_key=True)
    event_type = Column(String(128), primary_key=True)
    window_end = Column(DateTime, nullable=False)
    event_count = Column(Integer, nullable=False)

    def __repr__(self) -> str:
        return (
            f"<FlinkEventCount window_start={self.window_start!r} "
            f"event_type={self.event_type!r} event_count={self.event_count!r}>"
        )


class DailyEventCount(Base):
    """One row of the Dagster job's output: how many events of one type
    were stored on one calendar day (UTC).

    Written by the daily Dagster job (app.dagster_defs), read by
    GET /stats/daily. The primary key is (day, event_type), so a
    re-run for a day that already has rows overwrites them instead of
    duplicating them (see app.dagster_ops.DAILY_UPSERT_SQL).
    """

    __tablename__ = "daily_event_counts"

    day = Column(Date, primary_key=True)
    event_type = Column(String(128), primary_key=True)
    event_count = Column(Integer, nullable=False)

    def __repr__(self) -> str:
        return (
            f"<DailyEventCount day={self.day!r} "
            f"event_type={self.event_type!r} event_count={self.event_count!r}>"
        )
