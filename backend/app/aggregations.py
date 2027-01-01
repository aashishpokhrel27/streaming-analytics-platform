"""Aggregation endpoints: counts by event type and throughput over time.

Both endpoints aggregate in SQL (GROUP BY) so the database does the
counting; the API only shapes the result and fills in empty buckets.
"""

from datetime import date, datetime, timedelta, timezone

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import Integer, func, select
from sqlalchemy.orm import Session

from .db import get_db
from .models import DailyEventCount, Event, FlinkEventCount

router = APIRouter(prefix="/stats", tags=["stats"])

# Bucket sizes the throughput endpoint accepts, in seconds. The choices
# keep bucket counts small (a 24h window at 60s buckets would be 1,440
# bars) while staying fine-grained for short windows.
ALLOWED_BUCKETS = (60, 300, 900, 3600)
MAX_WINDOW_MINUTES = 1440  # 24 hours


class ByTypeCount(BaseModel):
    """How many events of one type were stored."""

    event_type: str
    count: int


class ByTypeResponse(BaseModel):
    """Counts by event type, most common first, plus the overall total."""

    total: int
    by_type: list[ByTypeCount]


class ThroughputBucket(BaseModel):
    """Events received in one time bucket."""

    bucket_start: datetime
    count: int


class ThroughputResponse(BaseModel):
    """Events per bucket over the requested window, oldest bucket first.

    Buckets with no events are included with count 0 so a chart can draw
    a continuous series.
    """

    window_minutes: int
    bucket_seconds: int
    start: datetime
    end: datetime
    buckets: list[ThroughputBucket]


def _bucket_epoch(db: Session, bucket_seconds: int):
    """SQL expression for the epoch second of the bucket an event falls in.

    Postgres has extract(epoch) and SQLite has strftime('%s'); both give
    seconds since the epoch, so integer division by the bucket size gives
    the bucket index in either database.
    """
    if db.bind.dialect.name == "postgresql":
        return func.cast(
            func.floor(func.extract("epoch", Event.received_at) / bucket_seconds),
            Integer,
        )
    return func.cast(
        func.strftime("%s", Event.received_at) / bucket_seconds, Integer
    )


def _filters(source, start, end):
    """Shared filters for the aggregation queries."""
    filters = []
    if source is not None:
        filters.append(Event.source == source)
    if start is not None:
        filters.append(Event.received_at >= start)
    if end is not None:
        filters.append(Event.received_at <= end)
    return filters


@router.get("/by-type", response_model=ByTypeResponse)
def counts_by_type(
    source: str | None = Query(None, description="Only events from this source"),
    start: datetime | None = Query(
        None, description="Only events received at or after this time (ISO 8601)"
    ),
    end: datetime | None = Query(
        None, description="Only events received at or before this time (ISO 8601)"
    ),
    db: Session = Depends(get_db),
) -> ByTypeResponse:
    """Count stored events grouped by event type, most common first."""
    filters = _filters(source, start, end)
    rows = db.execute(
        select(Event.event_type, func.count().label("count"))
        .where(*filters)
        .group_by(Event.event_type)
        .order_by(func.count().desc(), Event.event_type.asc())
    ).all()
    return ByTypeResponse(
        total=sum(row.count for row in rows),
        by_type=[
            ByTypeCount(event_type=row.event_type, count=row.count) for row in rows
        ],
    )


@router.get("/throughput", response_model=ThroughputResponse)
def throughput(
    window_minutes: int = Query(
        60, ge=1, le=MAX_WINDOW_MINUTES, description="How far back to look, in minutes"
    ),
    bucket_seconds: int = Query(
        60,
        description="Bucket size in seconds; one of 60, 300, 900, 3600",
    ),
    source: str | None = Query(None, description="Only events from this source"),
    db: Session = Depends(get_db),
) -> ThroughputResponse:
    """Count events per time bucket over the last `window_minutes`.

    The window ends at the current time and starts `window_minutes`
    earlier; bucket edges are aligned to the clock (whole minutes, 5
    minutes, 15 minutes, or hours), not to the request time.
    """
    if bucket_seconds not in ALLOWED_BUCKETS:
        raise HTTPException(
            status_code=422,
            detail=f"bucket_seconds must be one of {list(ALLOWED_BUCKETS)}",
        )

    end = datetime.now(timezone.utc)
    start = end - timedelta(minutes=window_minutes)
    # Align the first bucket edge down to a whole bucket so the series
    # starts on a clock boundary.
    start_epoch = int(start.timestamp()) // bucket_seconds * bucket_seconds
    start = datetime.fromtimestamp(start_epoch, tz=timezone.utc)

    bucket = _bucket_epoch(db, bucket_seconds)
    filters = [Event.received_at >= start, Event.received_at < end]
    if source is not None:
        filters.append(Event.source == source)
    rows = db.execute(
        select(bucket.label("bucket"), func.count().label("count"))
        .where(*filters)
        .group_by(bucket)
        .order_by(bucket.asc())
    ).all()
    counts = {row.bucket: row.count for row in rows}

    buckets = []
    bucket_start = start_epoch
    end_epoch = int(end.timestamp())
    while bucket_start < end_epoch:
        buckets.append(
            ThroughputBucket(
                bucket_start=datetime.fromtimestamp(bucket_start, tz=timezone.utc),
                count=counts.get(bucket_start // bucket_seconds, 0),
            )
        )
        bucket_start += bucket_seconds

    return ThroughputResponse(
        window_minutes=window_minutes,
        bucket_seconds=bucket_seconds,
        start=start,
        end=end,
        buckets=buckets,
    )


class FlinkCountRow(BaseModel):
    """Events of one type counted by the Flink job in one window."""

    window_start: datetime
    window_end: datetime
    event_type: str
    event_count: int


class FlinkCountsResponse(BaseModel):
    """Flink-computed per-type windowed counts over the recent window."""

    window_minutes: int
    counts: list[FlinkCountRow]


@router.get("/flink", response_model=FlinkCountsResponse)
def flink_counts(
    window_minutes: int = Query(
        60, ge=1, le=MAX_WINDOW_MINUTES, description="How far back to look, in minutes"
    ),
    event_type: str | None = Query(
        None, description="Only counts for this event type"
    ),
    db: Session = Depends(get_db),
) -> FlinkCountsResponse:
    """Per-type event counts computed by the Apache Flink job.

    The job writes one row per (window, event type) into
    flink_event_counts; this endpoint reads the rows back, newest window
    first. Window bounds are naive UTC (see FlinkEventCount).
    """
    start = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(
        minutes=window_minutes
    )
    filters = [FlinkEventCount.window_start >= start]
    if event_type is not None:
        filters.append(FlinkEventCount.event_type == event_type)
    rows = (
        db.execute(
            select(FlinkEventCount)
            .where(*filters)
            .order_by(
                FlinkEventCount.window_start.desc(), FlinkEventCount.event_type.asc()
            )
        )
        .scalars()
        .all()
    )
    return FlinkCountsResponse(
        window_minutes=window_minutes,
        counts=[
            FlinkCountRow(
                window_start=row.window_start,
                window_end=row.window_end,
                event_type=row.event_type,
                event_count=row.event_count,
            )
            for row in rows
        ],
    )


class DailyCountRow(BaseModel):
    """Events of one type stored on one calendar day (UTC)."""

    day: date
    event_type: str
    event_count: int


class DailyCountsResponse(BaseModel):
    """Dagster-computed per-day per-type counts over the recent days."""

    days: int
    counts: list[DailyCountRow]


@router.get("/daily", response_model=DailyCountsResponse)
def daily_counts(
    days: int = Query(
        30, ge=1, le=365, description="How many days back to look"
    ),
    event_type: str | None = Query(
        None, description="Only counts for this event type"
    ),
    db: Session = Depends(get_db),
) -> DailyCountsResponse:
    """Per-day per-type event counts computed by the Dagster job.

    The job writes one row per (day, event type) into
    daily_event_counts; this endpoint reads the rows back, newest day
    first. Days are UTC calendar days of `received_at`.
    """
    start = date.today() - timedelta(days=days - 1)
    filters = [DailyEventCount.day >= start]
    if event_type is not None:
        filters.append(DailyEventCount.event_type == event_type)
    rows = (
        db.execute(
            select(DailyEventCount)
            .where(*filters)
            .order_by(
                DailyEventCount.day.desc(), DailyEventCount.event_type.asc()
            )
        )
        .scalars()
        .all()
    )
    return DailyCountsResponse(
        days=days,
        counts=[
            DailyCountRow(
                day=row.day,
                event_type=row.event_type,
                event_count=row.event_count,
            )
            for row in rows
        ],
    )
