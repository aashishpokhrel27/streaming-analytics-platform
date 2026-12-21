"""Event query API: list stored events with filters and pagination."""

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict, field_validator
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .db import get_db
from .models import Event

router = APIRouter()

MAX_LIMIT = 100


class EventOut(BaseModel):
    """One stored event, as returned by the query API."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    event_type: str
    source: str
    payload: dict | None
    schema_version: int = 1
    received_at: datetime | None

    @field_validator("received_at")
    @classmethod
    def _assume_utc(cls, value: datetime | None) -> datetime | None:
        """Timestamps are always UTC; attach the marker when the database
        driver returns a naive datetime (e.g. SQLite in tests)."""
        if value is not None and value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value


class EventsResponse(BaseModel):
    """A page of events plus the total matching the filters."""

    events: list[EventOut]
    total: int
    limit: int
    offset: int


def _as_utc(value: datetime | None) -> datetime | None:
    """Treat a naive datetime as UTC so it compares cleanly with the
    timezone-aware `received_at` column."""
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


@router.get("/events", response_model=EventsResponse)
def list_events(
    event_type: str | None = Query(None, description="Only events of this type"),
    source: str | None = Query(None, description="Only events from this source"),
    start: datetime | None = Query(
        None, description="Only events received at or after this time (ISO 8601)"
    ),
    end: datetime | None = Query(
        None, description="Only events received at or before this time (ISO 8601)"
    ),
    limit: int = Query(50, ge=1, le=MAX_LIMIT, description="Page size, max 100"),
    offset: int = Query(0, ge=0, description="Number of matching events to skip"),
    db: Session = Depends(get_db),
) -> EventsResponse:
    """List stored events, newest first, with optional filters."""
    start = _as_utc(start)
    end = _as_utc(end)
    if start is not None and end is not None and start > end:
        raise HTTPException(
            status_code=422, detail="start must be at or before end"
        )

    filters = []
    if event_type is not None:
        filters.append(Event.event_type == event_type)
    if source is not None:
        filters.append(Event.source == source)
    if start is not None:
        filters.append(Event.received_at >= start)
    if end is not None:
        filters.append(Event.received_at <= end)

    total = db.execute(
        select(func.count()).select_from(Event).where(*filters)
    ).scalar_one()
    rows = db.execute(
        select(Event)
        .where(*filters)
        .order_by(Event.received_at.desc(), Event.id.desc())
        .offset(offset)
        .limit(limit)
    ).scalars().all()

    return EventsResponse(
        events=[EventOut.model_validate(row) for row in rows],
        total=total,
        limit=limit,
        offset=offset,
    )
