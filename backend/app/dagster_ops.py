"""Pure helpers for the Dagster orchestration (app.dagster_defs).

These functions have no Dagster dependency, so they are unit-tested
without it: the definitions module (app.dagster_defs) wires them into
assets, jobs and a schedule, and tests/test_dagster_defs.py covers the
wiring with a stubbed `dagster` module.

The daily summary is the batch side of the pipeline: the consumer
stores events as they arrive, the Flink job counts them in the stream,
and the Dagster job rolls them up once a day into
`daily_event_counts`, one row per (day, event type), so a dashboard or
a report can read a whole day without scanning the events table.
"""

from datetime import date, datetime

from sqlalchemy import func, text
from sqlalchemy.orm import Session

from .models import DailyEventCount, Event

# Upsert for one daily count row. The (day, event_type) pair is the
# primary key of daily_event_counts, so re-running the job for a day
# that already has rows (a manual materialization, a re-run after a
# failure, or a second run in the same day) overwrites the same rows
# instead of duplicating them. The syntax is supported by both
# Postgres and SQLite.
DAILY_UPSERT_SQL = """\
INSERT INTO daily_event_counts (day, event_type, event_count)
VALUES (:day, :event_type, :event_count)
ON CONFLICT (day, event_type) DO UPDATE
SET event_count = EXCLUDED.event_count\
"""


def _day_key(value) -> date:
    """Normalize a GROUP BY day value to a date.

    Postgres `date(timestamp)` returns a date; SQLite `date()` returns
    a "YYYY-MM-DD" string. Both are accepted so the same query works
    against either database.
    """
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def compute_daily_counts(session: Session) -> list[dict]:
    """Count stored events per (day, event type).

    The day is the UTC calendar day of `received_at`. Returns one dict
    per (day, event type) with keys `day` (a date), `event_type`, and
    `event_count`, ordered oldest day first.
    """
    day = func.date(Event.received_at)
    rows = (
        session.query(day.label("day"), Event.event_type, func.count().label("count"))
        .group_by(day, Event.event_type)
        .order_by(day.asc(), Event.event_type.asc())
        .all()
    )
    return [
        {
            "day": _day_key(row.day),
            "event_type": row.event_type,
            "event_count": row.count,
        }
        for row in rows
    ]


def upsert_daily_counts(session: Session, rows: list[dict]) -> int:
    """Write daily count rows into `daily_event_counts` (upsert).

    Creates the table first if it does not exist yet: the Dagster
    services do not run the backend, so its startup table creation may
    never have run. Returns the number of rows written.
    """
    DailyEventCount.__table__.create(bind=session.get_bind(), checkfirst=True)
    for row in rows:
        session.execute(
            text(DAILY_UPSERT_SQL),
            {
                "day": row["day"],
                "event_type": row["event_type"],
                "event_count": row["event_count"],
            },
        )
    session.commit()
    return len(rows)


def materialize_daily_counts(session: Session) -> list[dict]:
    """Compute the daily counts from the events table and store them.

    One call does the whole daily-summary step; the Dagster asset is a
    thin wrapper around it. Returns the rows that were written.
    """
    rows = compute_daily_counts(session)
    upsert_daily_counts(session, rows)
    return rows
