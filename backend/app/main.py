"""FastAPI application: health check and event ingestion."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from kafka.errors import KafkaError
from pydantic import BaseModel

from . import models  # noqa: F401  (imported so models register on Base)
from .config import settings
from .db import Base, engine
from .aggregations import router as stats_router
from .events import router as events_router
from .kafka_producer import publish_event

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Create tables on startup. A missing database must not stop the app
    from starting (health checks and tests still need to work), so a failure
    here is logged and the app keeps running; the database is required for
    the consumer, not for the API process itself."""
    try:
        Base.metadata.create_all(bind=engine)
    except Exception:
        logger.warning("Could not create tables at startup; database unavailable")
    yield


app = FastAPI(title=settings.app_name, lifespan=lifespan)
app.include_router(events_router)
app.include_router(stats_router)


class EventIn(BaseModel):
    event_type: str
    source: str = "api"
    payload: dict = {}


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "service": settings.app_name,
        "environment": settings.environment,
    }


@app.post("/events", status_code=202)
def ingest_event(event: EventIn) -> dict:
    """Publish an event to Kafka for the consumer to store."""
    try:
        publish_event(event.event_type, event.payload, source=event.source)
    except KafkaError:
        logger.exception("Failed to publish event type=%s", event.event_type)
        raise HTTPException(status_code=503, detail="Event broker unavailable")
    return {"status": "accepted", "event_type": event.event_type}
