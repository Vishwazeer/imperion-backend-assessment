"""Structured JSON logging shared by FastAPI and Celery.

Context (correlation_id, tenant_id, lead_id) lives in contextvars so every log line
emitted inside a request or task carries it without threading it through call sites.
"""
import json
import logging
import sys
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any

correlation_id_var: ContextVar[str | None] = ContextVar("correlation_id", default=None)
tenant_id_var: ContextVar[str | None] = ContextVar("tenant_id", default=None)
lead_id_var: ContextVar[str | None] = ContextVar("lead_id", default=None)

# Never emitted even if a caller passes them by mistake.
_REDACTED_KEYS = {"webhook_secret", "secret", "api_key", "authorization", "x-api-key", "password"}


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "event": getattr(record, "event", None) or record.getMessage(),
            "correlation_id": correlation_id_var.get(),
            "tenant_id": tenant_id_var.get(),
            "lead_id": lead_id_var.get(),
        }
        for key, value in getattr(record, "fields", {}).items():
            out[key] = "[REDACTED]" if key.lower() in _REDACTED_KEYS else value
        if record.exc_info:
            out["exc_type"] = record.exc_info[0].__name__ if record.exc_info[0] else None
        return json.dumps(out, default=str)


def setup_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)


def log_event(logger: logging.Logger, event: str, level: int = logging.INFO, **fields: Any) -> None:
    """Emit one structured event. Explicit tenant_id/lead_id fields override the contextvars."""
    logger.log(level, event, extra={"event": event, "fields": fields})
