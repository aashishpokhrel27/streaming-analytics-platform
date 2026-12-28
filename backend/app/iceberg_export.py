"""Export stored events from Postgres to the Iceberg table.

Run as a one-off job (or on a schedule) with:

    python -m app.iceberg_export

or in Docker Compose:

    docker compose --profile tools run --rm export-iceberg

The export reads every row of the Postgres ``events`` table, in id
order, and appends it to the Iceberg table owned by
:class:`app.iceberg_sink.IcebergSink`. It is an append-only archive:
rows already exported are exported again on the next run, so run it
against a fresh warehouse, or delete the warehouse between runs, when
exact-once counts matter. (Incremental, watermark-based export is the
natural next step; see the README section on the Iceberg sink.)

The export itself never touches Kafka: it only reads what the consumer
already stored, so a failed export cannot lose or duplicate live
events.
"""

import logging
from collections.abc import Callable

from sqlalchemy.orm import Session

from .config import settings
from .db import SessionLocal
from .iceberg_sink import IcebergSink
from .logging_config import setup_logging
from .models import Event

logger = logging.getLogger(__name__)


def export_events_to_iceberg(
    session_factory: Callable[[], Session] = SessionLocal,
    sink: IcebergSink | None = None,
) -> int:
    """Export all stored events to Iceberg; returns the number written."""
    sink = sink or IcebergSink()
    session = session_factory()
    try:
        rows = session.query(Event).order_by(Event.id).all()
    finally:
        session.close()
    events = [
        {
            "id": row.id,
            "event_type": row.event_type,
            "source": row.source,
            "payload": row.payload,
            "schema_version": row.schema_version,
            "received_at": row.received_at,
        }
        for row in rows
    ]
    written = sink.append_events(events)
    logger.info(
        "Exported %s of %s stored event(s) to Iceberg table %s at %s",
        written,
        len(events),
        sink.table_identifier,
        sink.table_location(),
    )
    return written


if __name__ == "__main__":
    setup_logging()
    logger.info(
        "Starting Iceberg export to warehouse=%s table=%s.%s",
        settings.iceberg_warehouse_path,
        settings.iceberg_namespace,
        settings.iceberg_table,
    )
    written = export_events_to_iceberg()
    print(f"Exported {written} event(s) to the Iceberg table.")
