"""Dagster orchestration for the streaming platform.

The hot path (Kafka to Postgres) and the stream job (Flink) run on
their own; Dagster owns the batch side: once a day it rolls the stored
events up into `daily_event_counts` and archives them to the Iceberg
table. The three assets form one pipeline:

    stored_events --> daily_event_counts
                  \\-> iceberg_archive

`stored_events` is the ordering anchor: it reads the events table and
reports how many events are stored, so the two downstream assets only
run after a successful read. The daily job materializes all three
assets, and the schedule runs it every day at 02:00 UTC
(`DAGSTER_DAILY_CRON`).

The code location is this module (`python_module: app.dagster_defs` in
dagster/workspace.yaml); the webserver and daemon run in Compose (see
dagster/Dockerfile). The pure logic lives in app.dagster_ops so it can
be tested without Dagster installed.
"""

from dagster import (
    AssetExecutionContext,
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    MetadataValue,
    ScheduleDefinition,
    asset,
    define_asset_job,
)

from .config import settings
from .dagster_ops import materialize_daily_counts
from .db import SessionLocal
from .iceberg_export import export_events_to_iceberg
from .models import Event


@asset
def stored_events(context: AssetExecutionContext) -> dict:
    """What is stored in Postgres right now: the anchor the batch
    assets depend on.

    Returns the total stored events, the latest event id, and the
    latest received time, also attached as asset metadata so the
    Dagster UI shows them on the materialization.
    """
    session = SessionLocal()
    try:
        total = session.query(Event).count()
        latest = (
            session.query(Event).order_by(Event.id.desc()).first()
        )
    finally:
        session.close()
    result = {
        "total_events": total,
        "latest_event_id": latest.id if latest else None,
        "latest_received_at": (
            latest.received_at.isoformat() if latest else None
        ),
    }
    context.add_output_metadata(
        {
            "total_events": MetadataValue.int(total),
            "latest_event_id": MetadataValue.int(result["latest_event_id"] or 0),
        }
    )
    return result


@asset(deps=[stored_events])
def daily_event_counts(context: AssetExecutionContext) -> list[dict]:
    """Per-day per-type counts, rolled up from the events table.

    Writes one row per (day, event type) into `daily_event_counts`;
    re-running a day overwrites its rows (see
    app.dagster_ops.DAILY_UPSERT_SQL), so a failed run can simply be
    retried. Served by GET /stats/daily.
    """
    session = SessionLocal()
    try:
        rows = materialize_daily_counts(session)
    finally:
        session.close()
    context.add_output_metadata(
        {
            "rows_written": MetadataValue.int(len(rows)),
            "days": MetadataValue.int(len({row["day"] for row in rows})),
        }
    )
    return rows


@asset(deps=[stored_events])
def iceberg_archive(context: AssetExecutionContext) -> dict:
    """Archive the stored events to the Iceberg table.

    Reuses the one-shot export job (app.iceberg_export): it reads every
    row of the events table and appends it to `analytics.events`. The
    export is append-only with no watermark, so running it twice
    exports every row twice; see the README section on the Iceberg sink.
    """
    written = export_events_to_iceberg()
    context.add_output_metadata({"events_written": MetadataValue.int(written)})
    return {"events_written": written}


daily_pipeline_job = define_asset_job(
    "daily_pipeline_job", selection=AssetSelection.all()
)

daily_pipeline_schedule = ScheduleDefinition(
    job=daily_pipeline_job,
    cron_schedule=settings.dagster_daily_cron,
    default_status=DefaultScheduleStatus.RUNNING,
)

defs = Definitions(
    assets=[stored_events, daily_event_counts, iceberg_archive],
    jobs=[daily_pipeline_job],
    schedules=[daily_pipeline_schedule],
)
