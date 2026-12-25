"""FastAPI application: health check and event ingestion."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from kafka.errors import KafkaError
from pydantic import BaseModel, Field, ValidationError

from . import models  # noqa: F401  (imported so models register on Base)
from .aggregations import router as stats_router
from .config import settings
from .db import Base, engine
from .events import router as events_router
from .kafka_producer import publish_event
from .logging_config import setup_logging
from .observability import observability_middleware
from .observability import router as metrics_router
from .schemas import (
    UnknownSchemaVersionError,
    router as schemas_router,
    validate_event,
)

logger = logging.getLogger(__name__)

# Structured JSON logging from the moment the app is imported, so
# anything logged during startup is already JSON. The lifespan hook
# below re-applies it after uvicorn has configured its own loggers.
setup_logging()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Create tables on startup. A missing database must not stop the app
    from starting (health checks and tests still need to work), so a failure
    here is logged and the app keeps running; the database is required for
    the consumer, not for the API process itself."""
    setup_logging()
    logger.info(
        "Backend starting",
        extra={"environment": settings.environment},
    )
    try:
        Base.metadata.create_all(bind=engine)
    except Exception:
        logger.warning("Could not create tables at startup; database unavailable")
    yield


app = FastAPI(title=settings.app_name, lifespan=lifespan)
app.middleware("http")(observability_middleware)
app.include_router(events_router)
app.include_router(stats_router)
app.include_router(schemas_router)
app.include_router(metrics_router)


class EventIn(BaseModel):
    event_type: str
    source: str = "api"
    payload: dict = {}
    # Version of the event type's registered schema the payload follows.
    # Unknown types accept any version; known types reject unregistered ones.
    schema_version: int = Field(default=1, ge=1)


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "service": settings.app_name,
        "environment": settings.environment,
    }


@app.post("/events", status_code=202)
def ingest_event(event: EventIn) -> dict:
    """Validate the payload against its event schema, then publish it to
    Kafka for the consumer to store. A payload that does not match the
    schema for its type and version is rejected with 422 before anything
    reaches the topic."""
    try:
        payload = validate_event(event.event_type, event.payload, event.schema_version)
    except UnknownSchemaVersionError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except ValidationError as exc:
        # Only the JSON-safe parts of each error: the raw errors can carry
        # a `ctx` with values (e.g. a compiled pattern) that do not encode.
        raise HTTPException(
            status_code=422,
            detail=[
                {"loc": list(error["loc"]), "msg": error["msg"], "type": error["type"]}
                for error in exc.errors()
            ],
        )
    try:
        publish_event(
            event.event_type,
            payload,
            source=event.source,
            schema_version=event.schema_version,
        )
    except KafkaError:
        logger.exception("Failed to publish event type=%s", event.event_type)
        raise HTTPException(status_code=503, detail="Event broker unavailable")
    return {
        "status": "accepted",
        "event_type": event.event_type,
        "schema_version": event.schema_version,
    }
