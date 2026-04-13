"""
Central structured (JSON) logging setup and correlation-id context helpers.

This module provides:
- configure_logging(service_name, level): set up root logger with a JSON formatter and a filter
  that injects service and correlation_id into every LogRecord.
- get_logger(name): convenience wrapper returning a standard logger (no adapter needed because
  the filter/formatter includes correlation id and service for every record).
- contextvar-based correlation id helpers: set_correlation_id, get_correlation_id, clear_correlation_id.

Implementation notes:
- We avoid adding external dependencies by implementing a tiny JSON formatter that emits
  a single JSON object per log line including timestamp(levelname), service, logger name,
  message, correlation_id and exception fields when present.
- contextvars ensures async request-local correlation ids are preserved across awaits.
"""
from __future__ import annotations

import logging
import json
import time
import traceback
from datetime import datetime
from typing import Optional
import contextvars

# Context var storing the current correlation id for the executing context (async-safe)
_correlation_id_var: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar("correlation_id", default=None)


# -------------------------- Correlation ID utilities --------------------------
def set_correlation_id(value: str) -> None:
    """Set the correlation id for the current context."""
    _correlation_id_var.set(value)


def get_correlation_id() -> Optional[str]:
    """Return the correlation id for the current context, or None if not set."""
    return _correlation_id_var.get()


def clear_correlation_id() -> None:
    """Clear the correlation id for the current context by resetting to None."""
    # There's no direct "clear", but set default None to overwrite it.
    _correlation_id_var.set(None)


# -------------------------- Logging Formatter & Filter --------------------------


class CorrelationFilter(logging.Filter):
    """Logging filter that injects service name and correlation id into LogRecords.

    The JSON formatter will pick these attributes up from the record. Using a filter
    means any logging call (even third-party libraries) will get these attributes
    added when the logger emits a record (as long as the filter is attached to the
    handler or logger hierarchy).
    """

    def __init__(self, service_name: str):
        super().__init__()
        self.service_name = service_name

    def filter(self, record: logging.LogRecord) -> bool:
        # Inject service name and correlation id attributes used by our formatter.
        record.service = self.service_name
        record.correlation_id = get_correlation_id()
        return True


class JSONFormatter(logging.Formatter):
    """A tiny structured JSON formatter for logs.

    The formatter emits a single JSON object per log line with selected fields:
      - timestamp (ISO8601 UTC)
      - level
      - logger
      - service
      - correlation_id
      - message
      - optionally: exception / stacktrace when an exception is present
      - and any available extras set on the LogRecord (e.g., user_id, event_type)

    We avoid heavy introspection and just include common fields to keep logs easy to query.
    """

    def format(self, record: logging.LogRecord) -> str:
        # Base dict with canonical fields
        ts = datetime.utcfromtimestamp(record.created).isoformat() + "Z"
        log_record = {
            "timestamp": ts,
            "level": record.levelname,
            "logger": record.name,
            "service": getattr(record, "service", None),
            "correlation_id": getattr(record, "correlation_id", None),
            "message": record.getMessage(),
        }

        # Include exception info when present
        if record.exc_info:
            # Format exception message and stacktrace
            exc_text = self.formatException(record.exc_info)
            log_record["exception"] = str(record.exc_info[1])
            log_record["stacktrace"] = exc_text
        elif hasattr(record, "stack_info") and record.stack_info:
            log_record["stacktrace"] = record.stack_info

        # Include extra attributes that might be useful for observability (best-effort)
        # Common extras to propagate: user_id, event_type, item_id, partition, offset, topic
        for extra in ("user_id", "event_type", "item_id", "partition", "offset", "topic", "kafka_partition", "kafka_offset"):
            val = getattr(record, extra, None)
            if val is not None:
                log_record[extra] = val

        # If the record has an 'extra' attribute that is a dict, merge it (conservative)
        extra_payload = getattr(record, "extra", None)
        if isinstance(extra_payload, dict):
            # Avoid overwriting existing top-level fields; only add non-conflicting keys
            for k, v in extra_payload.items():
                if k not in log_record:
                    log_record[k] = v

        # Ensure JSON serializable: fallback to str() for non-serializable objects
        def _safe_serialize(v):
            try:
                json.dumps(v)
                return v
            except Exception:
                return str(v)

        safe_record = {k: _safe_serialize(v) for k, v in log_record.items() if v is not None}

        return json.dumps(safe_record, ensure_ascii=False)


# -------------------------- Configuration Entrypoint --------------------------


def configure_logging(service_name: str, level: str = "INFO") -> None:
    """Configure root logging to emit structured JSON logs to stdout.

    This function is idempotent: calling multiple times will replace existing
    handlers on the root logger with a single StreamHandler using a JSONFormatter.
    """
    root = logging.getLogger()

    # Parse level and set on root logger
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    root.setLevel(numeric_level)

    # Remove existing handlers to avoid duplicate logs in environments where
    # logging.basicConfig may have been called elsewhere (eg. tests / uvicorn)
    for h in list(root.handlers):
        root.removeHandler(h)

    # Create stream handler writing to stderr (conventional for structured logs)
    handler = logging.StreamHandler()
    handler.setLevel(numeric_level)

    # Attach JSON formatter and the correlation filter
    handler.setFormatter(JSONFormatter())
    handler.addFilter(CorrelationFilter(service_name=service_name))

    # Add handler to the root logger
    root.addHandler(handler)


def get_logger(name: Optional[str] = None) -> logging.Logger:
    """Return a logger instance. The logger will inherit the root handler/filter configured
    by configure_logging, so log messages will include service and correlation id automatically.
    """
    return logging.getLogger(name) if name else logging.getLogger()
