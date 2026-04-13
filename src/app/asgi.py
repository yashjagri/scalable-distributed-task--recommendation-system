"""
ASGI module that exposes a single FastAPI `app` object to run the HTTP API.

This module simply re-exports the existing ingest API app which already wires the
recommendations router and health endpoints. By exposing a stable import path
(app.asgi:app) we make it convenient for uvicorn to run the correct application.

Keep this module minimal and import-time side-effects small: the actual app instance
is created inside app.ingest_api and is reused here.
"""
from __future__ import annotations

# The ingest_api module already composes the main FastAPI application and registers
# the recommendations router and health endpoint. Re-export that app here as the
# canonical ASGI application used by deployment entrypoints (uvicorn/app servers).
# Import is intentionally at module import time because ingest_api configures its own
# startup/shutdown handlers for the Kafka producer.
from app.ingest_api import app  # type: ignore

__all__ = ["app"]
