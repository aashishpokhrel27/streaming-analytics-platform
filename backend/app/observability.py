"""Observability: Prometheus metrics and per-request timing.

What this module provides:

- A ``GET /metrics`` endpoint (Prometheus text exposition) with the
  standard process metrics plus the counters and histogram below.
- Middleware that times every request, returns the id and duration in
  ``X-Request-ID`` / ``X-Process-Time`` response headers, and writes one
  structured log line per request (method, path, status, duration).
- Counters the producer and consumer update as events flow through the
  pipeline, so ``/metrics`` shows the health of the whole path, not
  just the HTTP layer.

The ``/metrics`` endpoint itself is not counted in ``http_requests_total``:
a scrape would otherwise count itself and inflate the numbers.
"""

import logging
import time
import uuid

from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.requests import Request

from .logging_config import request_id_var

logger = logging.getLogger(__name__)

# Total HTTP requests, labelled by method, route template, and status.
# The route label is the template ("/events"), never the raw path, so a
# path parameter cannot explode the number of series.
http_requests_total = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["method", "route", "status"],
)
# Request duration in seconds, same labels minus status.
http_request_duration_seconds = Histogram(
    "http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "route"],
)
# Events the API published to Kafka, by event type.
events_published_total = Counter(
    "events_published_total",
    "Events published to the Kafka topic",
    ["event_type"],
)
# Events the consumer stored in Postgres, by event type.
events_stored_total = Counter(
    "events_stored_total",
    "Events stored in Postgres by the consumer",
    ["event_type"],
)
# Events the consumer sent to the dead-letter topic, by error type.
events_dead_lettered_total = Counter(
    "events_dead_lettered_total",
    "Events sent to the dead-letter topic",
    ["error_type"],
)

router = APIRouter()


@router.get("/metrics")
def metrics() -> Response:
    """Prometheus exposition format: counters, histograms, process stats."""
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def _route_label(request: Request) -> str:
    """Route template for the request, or "unknown" when it matched none."""
    route = request.scope.get("route")
    return route.path if route is not None else "unknown"


def _record(method: str, route: str, status: int, duration: float) -> None:
    http_requests_total.labels(method=method, route=route, status=str(status)).inc()
    http_request_duration_seconds.labels(method=method, route=route).observe(duration)


async def observability_middleware(request: Request, call_next):
    """Time the request, tag it with an id, log it, record metrics.

    The request id comes from an incoming ``X-Request-ID`` header when
    the caller supplies one (so a client can trace its own request), and
    is otherwise a fresh UUID. It is echoed in the response headers and
    attached to every structured log line written while the request is
    handled. ``X-Process-Time`` reports the handler duration in seconds.
    """
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    token = request_id_var.set(request_id)
    start = time.perf_counter()
    try:
        response = await call_next(request)
    except Exception:
        duration = time.perf_counter() - start
        route = _route_label(request)
        if request.url.path != "/metrics":
            _record(request.method, route, 500, duration)
        logger.exception(
            "Request failed",
            extra={
                "method": request.method,
                "path": request.url.path,
                "status_code": 500,
                "duration_ms": round(duration * 1000, 3),
            },
        )
        raise
    else:
        duration = time.perf_counter() - start
        response.headers["X-Request-ID"] = request_id
        response.headers["X-Process-Time"] = f"{duration:.4f}"
        if request.url.path != "/metrics":
            _record(
                request.method, _route_label(request), response.status_code, duration
            )
        logger.info(
            "Request completed",
            extra={
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "duration_ms": round(duration * 1000, 3),
            },
        )
        return response
    finally:
        # Reset after the log line above, so it still carries the id.
        request_id_var.reset(token)
