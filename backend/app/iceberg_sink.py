"""Apache Iceberg sink: archive stored events as an Iceberg table.

The hot path stays Kafka -> Postgres. This module is the cold-storage
side of the pipeline: events already stored in Postgres are exported
in batches to an Iceberg table (see :mod:`app.iceberg_export`), so they
can be queried later with an Iceberg engine (Spark, Trino, DuckDB) with
schema evolution, partitioning, and time travel, instead of living only
in the operational database.

The table lives in a local filesystem warehouse (``file://``) with a
SQL catalog backed by SQLite, so the whole thing runs with free,
open-source software and no extra service: PyIceberg writes Parquet
data files and Iceberg metadata under the warehouse directory, and the
catalog database sits next to it. Point ``iceberg_warehouse_path`` at
shared storage (S3, GCS, ADLS) and swap the catalog URI to switch to a
remote setup; the table definition does not change.

Table ``analytics.events`` mirrors the Postgres ``events`` table:

- ``id``: the Postgres row id (optional; events that were never stored
  have none).
- ``event_type``, ``source``: as stored.
- ``payload``: the event payload serialized to a JSON string, so the
  table keeps one column per event field instead of one column per
  payload shape. The per-type payload schemas still live in
  ``app.schemas``; the payload string is the validated payload.
- ``schema_version``: which registered schema version the payload was
  validated against.
- ``received_at``: when the event was stored.

Partitioned by day(``received_at``) and ``event_type``, so a query for
one day or one type reads only the files it needs. Iceberg handles the
rest: new snapshots per append, old files kept until expired.
"""

import json
import logging
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import (
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from .config import settings

logger = logging.getLogger(__name__)

DEFAULT_NAMESPACE = "analytics"
DEFAULT_TABLE = "events"

# Field ids are stable: Iceberg tracks columns by id, so a later schema
# change (adding a column) keeps the old files readable.
TABLE_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "event_type", StringType(), required=True),
    NestedField(3, "source", StringType(), required=False),
    NestedField(4, "payload", StringType(), required=False),
    NestedField(5, "schema_version", IntegerType(), required=False),
    NestedField(6, "received_at", TimestamptzType(), required=False),
)

PARTITION_SPEC = PartitionSpec(
    PartitionField(
        source_id=6, field_id=1000, transform=DayTransform(), name="received_day"
    ),
    PartitionField(
        source_id=2, field_id=1001, transform=IdentityTransform(), name="event_type"
    ),
)

# PyArrow must match the Iceberg schema exactly: a plain pa.table()
# infers event_type as nullable and schema_version as int64, which
# PyIceberg rejects. Build every batch against this schema instead.
ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=True),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("source", pa.string(), nullable=True),
        pa.field("payload", pa.string(), nullable=True),
        pa.field("schema_version", pa.int32(), nullable=True),
        pa.field("received_at", pa.timestamp("us", tz="UTC"), nullable=True),
    ]
)


def event_to_record(event: dict[str, Any]) -> dict[str, Any]:
    """Convert one stored-event dict to an Iceberg row.

    Accepts the same shape ``GET /events`` returns (or an
    ``app.models.Event`` row turned into a dict): ``event_type``,
    ``source``, ``payload``, ``schema_version``, ``received_at``, and an
    optional ``id``. The payload dict becomes a JSON string; a missing
    ``received_at`` defaults to now, so an event without a stored
    timestamp still lands in today's partition instead of failing.
    """
    payload = event.get("payload")
    received_at = event.get("received_at")
    if received_at is None:
        received_at = datetime.now(timezone.utc)
    elif isinstance(received_at, str):
        received_at = datetime.fromisoformat(received_at)
    if received_at.tzinfo is None:
        received_at = received_at.replace(tzinfo=timezone.utc)
    return {
        "id": event.get("id"),
        "event_type": event["event_type"],
        "source": event.get("source"),
        "payload": None if payload is None else json.dumps(payload, sort_keys=True),
        "schema_version": event.get("schema_version", 1),
        "received_at": received_at,
    }


def record_to_event(record: dict[str, Any]) -> dict[str, Any]:
    """Convert one Iceberg row back to a stored-event dict."""
    payload = record.get("payload")
    return {
        "id": record.get("id"),
        "event_type": record["event_type"],
        "source": record.get("source"),
        "payload": None if payload is None else json.loads(payload),
        "schema_version": record.get("schema_version"),
        "received_at": record.get("received_at"),
    }


class IcebergSink:
    """Write stored events to an Iceberg table in a local warehouse.

    One instance owns one table. The catalog is created lazily (on the
    first ``ensure_table`` / ``append_events`` call), so importing the
    module never touches the filesystem.
    """

    def __init__(
        self,
        warehouse_path: str | Path | None = None,
        namespace: str = DEFAULT_NAMESPACE,
        table_name: str = DEFAULT_TABLE,
        catalog_uri: str | None = None,
    ):
        self.warehouse_path = Path(warehouse_path or settings.iceberg_warehouse_path)
        self.namespace = namespace
        self.table_name = table_name
        self.catalog_uri = catalog_uri or (
            f"sqlite:///{self.warehouse_path / 'catalog.db'}"
        )
        self._catalog: SqlCatalog | None = None
        self._table: Table | None = None

    @property
    def table_identifier(self) -> str:
        return f"{self.namespace}.{self.table_name}"

    @property
    def catalog(self) -> SqlCatalog:
        """The SQL catalog; created on first use."""
        if self._catalog is None:
            self.warehouse_path.mkdir(parents=True, exist_ok=True)
            self._catalog = SqlCatalog(
                "default",
                uri=self.catalog_uri,
                warehouse=f"file://{self.warehouse_path.resolve()}",
            )
        return self._catalog

    def ensure_table(self) -> Table:
        """Create the namespace and table if they do not exist yet, and
        return the table. Safe to call on every run: an existing table
        is loaded, not recreated."""
        if self._table is not None:
            return self._table
        catalog = self.catalog
        try:
            catalog.create_namespace(self.namespace)
        except Exception:
            # Namespace already exists (PyIceberg raises
            # NamespaceAlreadyExistsError); either way it is usable now.
            pass
        try:
            self._table = catalog.create_table(
                self.table_identifier,
                schema=TABLE_SCHEMA,
                partition_spec=PARTITION_SPEC,
            )
            logger.info(
                "Created Iceberg table %s at %s",
                self.table_identifier,
                self._table.location(),
            )
        except Exception:
            self._table = catalog.load_table(self.table_identifier)
        return self._table

    def append_events(self, events: Iterable[dict[str, Any]]) -> int:
        """Append events to the table, returning how many were written.

        An empty batch is a no-op that writes nothing (and creates no
        snapshot), so a scheduled export with no new events is cheap.
        """
        records = [event_to_record(event) for event in events]
        if not records:
            return 0
        table = self.ensure_table()
        batch = pa.Table.from_pylist(records, schema=ARROW_SCHEMA)
        table.append(batch)
        logger.info(
            "Appended %s event(s) to Iceberg table %s",
            len(records),
            self.table_identifier,
        )
        return len(records)

    def read_events(self, limit: int | None = None) -> list[dict[str, Any]]:
        """Read events back from the table, oldest first."""
        table = self.ensure_table()
        arrow_table = table.scan(limit=limit).to_arrow()
        rows = [record_to_event(row) for row in arrow_table.to_pylist()]
        # Oldest first; rows without a timestamp sort last.
        rows.sort(
            key=lambda row: (
                row["received_at"] is None,
                row["received_at"] or datetime.min.replace(tzinfo=timezone.utc),
            )
        )
        return rows

    def count(self) -> int:
        """Return how many events the table holds."""
        return len(self.ensure_table().scan().to_arrow())

    def table_location(self) -> str:
        """Return the warehouse path of the table's data and metadata."""
        return self.ensure_table().location()


__all__ = [
    "ARROW_SCHEMA",
    "DEFAULT_NAMESPACE",
    "DEFAULT_TABLE",
    "PARTITION_SPEC",
    "TABLE_SCHEMA",
    "IcebergSink",
    "event_to_record",
    "record_to_event",
]
