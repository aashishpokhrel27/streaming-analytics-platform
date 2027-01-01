"""Structured logging: one JSON object per log line.

Every log record becomes a single JSON object on stdout, so logs can be
shipped to a collector and queried by field instead of grepped as text.
Each line carries the timestamp (UTC, ISO 8601), level, logger name, and
message; anything passed via ``extra={...}`` is merged in as extra
fields, and the request id of the request being handled (when there is
one) is attached automatically from a context variable, so all log lines
from one request can be correlated.
"""

import json
import logging
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any

from .config import settings

# Id of the HTTP request currently being handled, if any. Set by the
# observability middleware (see app/observability.py); the consumer
# process leaves it unset, so its log lines simply omit the field.
request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)

# Attributes every LogRecord carries; anything else in the record's dict
# was passed in via extra={...} and belongs in the JSON output.
_RESERVED_ATTRS = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "thread",
        "threadName",
        # Added to LogRecord in Python 3.12; not a log field.
        "taskName",
        # Uvicorn's colourised duplicate of the message; the plain
        # "message" field already carries it.
        "color_message",
    }
)


class JsonFormatter(logging.Formatter):
    """Format a log record as one JSON object per line."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        request_id = request_id_var.get()
        if request_id is not None:
            payload["request_id"] = request_id
        for key, value in record.__dict__.items():
            if key not in _RESERVED_ATTRS:
                payload[key] = value
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging(level: str | None = None) -> None:
    """Attach the JSON formatter to this app's loggers.

    Only the ``app.*`` loggers (and uvicorn's, when the app runs under
    uvicorn) are touched; the root logger is left alone so pytest's log
    capture and any other handler keep working. Safe to call more than
    once: a logger's previous handlers are replaced, not duplicated.
    The level defaults to settings.log_level (``LOG_LEVEL`` env var).
    """
    log_level = (level or settings.log_level).upper()
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    for name in ("app", "uvicorn", "uvicorn.error", "uvicorn.access"):
        logger = logging.getLogger(name)
        logger.handlers = [handler]
        logger.setLevel(log_level)
    # Uvicorn's access/error loggers are children of "uvicorn": without
    # this, their records would be handled once by their own handler and
    # again by the parent's, printing every uvicorn line twice.
    logging.getLogger("uvicorn.error").propagate = False
    logging.getLogger("uvicorn.access").propagate = False
