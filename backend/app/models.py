"""Database models."""

from sqlalchemy import Column, DateTime, Integer, String, func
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
