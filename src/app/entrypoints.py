"""
Entrypoints module to run the API server or the Kafka worker as two separate
Linux processes. This module implements a tiny CLI with two commands:

- api: starts the FastAPI ASGI app using uvicorn
- worker: runs the Kafka consumer worker loop

Design/operational notes:
- All runtime configuration (host, port, log-level, worker counts, etc.) is read
  from environment variables (12-factor). Sensible defaults are provided.
- Logging is configured early using the project's existing logging_setup.configure_logging
  so all logs are structured and streamed to stdout/stderr (no file handlers).
- We do not daemonize; processes run in the foreground so systemd/journald can capture
  structured logs. Bin scripts / systemd units should call these entrypoints directly.

Usage examples (local dev):

  # Run API (ensure PYTHONPATH includes ./src so 'app' package is importable)
  PYTHONPATH=./src LOG_LEVEL=DEBUG API_HOST=127.0.0.1 API_PORT=8000 python -m app.entrypoints api

  # Run worker
  PYTHONPATH=./src KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m app.entrypoints worker

This file deliberately keeps imports lazy inside start_* functions so importing the
module (e.g. for tests) doesn't start network clients or producers/consumers.
"""
from __future__ import annotations

import os
import sys
import argparse
from typing import Optional

# Use the project's config & logging setup so behavior is consistent with the rest
from app import config
from app.logging_setup import configure_logging, get_logger


# --------------------------- Runtime defaults & helpers ---------------------------
# Read env variables with sane defaults. Prefer explicit env values but allow CLI overrides.
def _env_int(name: str, default: int) -> int:
    v = os.getenv(name)
    try:
        return int(v) if v is not None else default
    except Exception:
        return default


def _env_str(name: str, default: str) -> str:
    return os.getenv(name, default)


# Default API binding
DEFAULT_API_HOST = _env_str("API_HOST", "0.0.0.0")
DEFAULT_API_PORT = _env_int("API_PORT", 8000)
# How many uvicorn worker processes to spawn (uvicorn supports workers param). Keep default small.
DEFAULT_UVICORN_WORKERS = _env_int("UVICORN_WORKERS", 1)

# Logging defaults come from app.config but allow override via LOG_LEVEL env var
DEFAULT_LOG_LEVEL = os.getenv("LOG_LEVEL", config.LOG_LEVEL or "INFO")
# Optional override of service name to be injected into structured logs
DEFAULT_SERVICE_NAME = os.getenv("SERVICE_NAME", config.SERVICE_NAME or "recommendation-service")


# --------------------------- API server startup ---------------------------

def start_api(host: Optional[str] = None, port: Optional[int] = None, workers: Optional[int] = None, log_level: Optional[str] = None, service_name: Optional[str] = None) -> None:
    """Start the ASGI app using uvicorn.

    - host/port/workers/log_level may be provided or read from environment variables.
    - We configure structured logging using the existing logging_setup module.
    - This function imports the ASGI app lazily so tests importing this module don't
      accidentally trigger network clients.
    """
    # Resolve runtime options preferring explicit args then env defaults
    host = host or os.getenv("API_HOST") or DEFAULT_API_HOST
    port = int(port or os.getenv("API_PORT") or DEFAULT_API_PORT)
    workers = int(workers or os.getenv("UVICORN_WORKERS") or DEFAULT_UVICORN_WORKERS)
    log_level = (log_level or os.getenv("LOG_LEVEL") or DEFAULT_LOG_LEVEL).upper()
    service_name = service_name or os.getenv("SERVICE_NAME") or DEFAULT_SERVICE_NAME

    # Configure structured logging early so all import-time logs use the configured formatter
    configure_logging(service_name=service_name, level=log_level)
    logger = get_logger("entrypoints.api")

    # Import ASGI app lazily; the app is defined in app.ingest_api and wires other routers
    try:
        # Importing here ensures we apply logging first in case the app does any startup logging
        from app.asgi import app as asgi_app
    except Exception as exc:
        # If import fails, log with the configured structured logger and exit
        logger.exception("Failed to import ASGI app: %s", exc)
        raise

    # Use uvicorn to run the ASGI app. We pass access_log=False so uvicorn's access logs don't
    # interfere with our structured JSON logs. We intentionally do not set a complex log_config
    # so our configured root logger & handlers remain in control.
    import uvicorn

    logger.info("Starting API server", extra={"host": host, "port": port, "workers": workers})

    # uvicorn.run will block the current process; it respects keyboard signals and works fine
    # under systemd when running in foreground. workers>1 will spawn multiple worker processes.
    uvicorn.run(
        "app.asgi:app",
        host=host,
        port=port,
        log_level=log_level.lower(),
        workers=max(1, int(workers)),
        # Disable the default uvicorn access log to keep a single structured logging stream.
        access_log=False,
    )


# --------------------------- Worker startup ---------------------------

def start_worker(log_level: Optional[str] = None, service_name: Optional[str] = None) -> None:
    """Start the Kafka consumer worker loop.

    - Worker reads config from app.config (which reads env vars) so no need to pass many args.
    - Configure logging (structured) then import and run the worker. The worker module itself
      already exposes a run() function and performs defensive retries.
    """
    log_level = (log_level or os.getenv("LOG_LEVEL") or DEFAULT_LOG_LEVEL).upper()
    service_name = service_name or os.getenv("SERVICE_NAME") or (config.SERVICE_NAME or "processor-worker")

    # Configure logging so worker imports and code use structured logs
    configure_logging(service_name=service_name, level=log_level)
    logger = get_logger("entrypoints.worker")

    # Import worker implementation lazily. The module defines run() which contains the main loop.
    try:
        # Import the worker package (this will not start it yet)
        from app.processor import worker as worker_mod
    except Exception as exc:
        logger.exception("Failed to import worker module: %s", exc)
        raise

    logger.info("Starting worker process")

    # Call the worker's run function; it handles signals and does its own retry/backoff loops.
    # This will block until the worker exits.
    try:
        worker_mod.run()
    except Exception:
        logger.exception("Worker exited with an exception")
        raise


# --------------------------- CLI --------------------------------------------

def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Start the recommendation service components (api | worker)")
    sub = p.add_subparsers(dest="command", required=True)

    p_api = sub.add_parser("api", help="Start the FastAPI HTTP API server")
    p_api.add_argument("--host", default=os.getenv("API_HOST", DEFAULT_API_HOST), help="Host to bind to")
    p_api.add_argument("--port", type=int, default=int(os.getenv("API_PORT", DEFAULT_API_PORT)), help="Port to bind to")
    p_api.add_argument("--workers", type=int, default=int(os.getenv("UVICORN_WORKERS", DEFAULT_UVICORN_WORKERS)), help="Number of uvicorn worker processes")
    p_api.add_argument("--log-level", default=os.getenv("LOG_LEVEL", DEFAULT_LOG_LEVEL), help="Log level (DEBUG/INFO/WARN/ERROR)")
    p_api.add_argument("--service-name", default=os.getenv("SERVICE_NAME", DEFAULT_SERVICE_NAME), help="Service name injected into logs")

    p_worker = sub.add_parser("worker", help="Start the Kafka consumer worker")
    p_worker.add_argument("--log-level", default=os.getenv("LOG_LEVEL", DEFAULT_LOG_LEVEL), help="Log level (DEBUG/INFO/WARN/ERROR)")
    p_worker.add_argument("--service-name", default=os.getenv("SERVICE_NAME", config.SERVICE_NAME or "processor-worker"), help="Service name injected into logs")

    return p


def main(argv: Optional[list] = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "api":
        start_api(host=args.host, port=args.port, workers=args.workers, log_level=args.log_level, service_name=args.service_name)
    elif args.command == "worker":
        start_worker(log_level=args.log_level, service_name=args.service_name)
    else:
        parser.print_help()


if __name__ == "__main__":
    # When invoked as a module, pass through sys.argv[1:]
    main()
