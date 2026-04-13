"""
Lightweight, non-blocking health & readiness checks suitable for orchestration health probes.

Design goals / notes:
- Keep probes tiny and safe: no writes, minimal read (SELECT 1), PING-equivalent for Redis,
  and a TCP connect to the first Kafka bootstrap broker.
- Use asyncio.wait_for to enforce per-probe timeouts so probes never block the event loop
  for long. When synchronous client APIs are used (SQLAlchemy session, Redis wrapper) we
  offload the work into the threadpool via asyncio.to_thread to stay async-friendly.
- Integrate with existing logging and correlation id helpers so probe attempts/failures
  emit correlation-aware logs.
- Provide an APIRouter with two endpoints: GET /health (liveness only) and GET /ready
  (readiness with dependency checks). This router can be included into the main FastAPI
  app (and into the recommendations router) without creating heavy imports or circular refs.

This module intentionally keeps implementation minimal and defensive. It reports a
structured JSON describing per-dependency status and an overall readiness status.

"""
from __future__ import annotations

import asyncio
import time
import socket
import logging
from typing import Dict, Any, Optional

from fastapi import APIRouter, Request, HTTPException

from . import config
from .logging_setup import get_logger, set_correlation_id, clear_correlation_id

# Import local wiring for DB and cache. We use them in small synchronous operations
# run via asyncio.to_thread to avoid blocking the event loop.
from .db import SessionLocal
from .cache import get_default_cache

# Module-level start time used to calculate uptime_seconds for responses
_started_at = time.time()

# Per-module logger integrated with project logging setup
logger = get_logger("app.health")

# APIRouter export so both the ingest app and the recommendations router can include this
router = APIRouter()


# ----------------------------- Helper probe functions -----------------------------
# Each probe returns a small dict describing status and optional details / error.
# Probes are defensive: they never raise except for truly unexpected errors; the
# readiness_report orchestrator treats exceptions as failures.

async def check_postgres(timeout: float) -> Dict[str, Any]:
    """Run a trivial SELECT 1 against Postgres using the existing SessionLocal.

    We run the synchronous DB call in a threadpool using asyncio.to_thread so the
    async event loop remains responsive. The function times out via asyncio.wait_for.
    """

    def _sync_check() -> Dict[str, Any]:
        # Synchronous helper executed in a separate thread to avoid blocking the event loop.
        session = None
        try:
            session = SessionLocal()
            # Use a lightweight scalar SQL to validate connectivity. We keep the transaction
            # short and never modify data.
            session.execute("SELECT 1")
            return {"status": "ok", "details": "SELECT 1 succeeded"}
        except Exception as exc:  # Defensive: convert exceptions to structured failures
            logger.exception("Postgres health check failed: %s", exc)
            return {"status": "fail", "error": str(exc)}
        finally:
            # Ensure session closed in all paths
            if session is not None:
                try:
                    session.close()
                except Exception:
                    logger.exception("Failed to close DB session after health check")

    try:
        # Await the synchronous check within the configured timeout
        result = await asyncio.wait_for(asyncio.to_thread(_sync_check), timeout=timeout)
        return result
    except asyncio.TimeoutError:
        logger.warning("Postgres health check timed out after %.3fs", timeout)
        return {"status": "fail", "error": f"timeout after {timeout}s"}
    except Exception as exc:
        # Catch-all to avoid bubbling errors to the readiness endpoint
        logger.exception("Unexpected exception in check_postgres: %s", exc)
        return {"status": "fail", "error": str(exc)}


async def check_redis(timeout: float) -> Dict[str, Any]:
    """Perform a lightweight Redis availability check using the existing cache wrapper.

    We don't rely on a cache.get returning a value — many caches will return None for a
    missing key. Instead we trigger the cache's initialization and inspect whether it
    successfully connected. We run client init / ping in a thread so we avoid blocking.
    """

    def _sync_check() -> Dict[str, Any]:
        try:
            cache = get_default_cache()
            # Use the cache's internal initialization path; _ensure_client is internal but
            # stable in this project and lets us detect connectivity. We call it defensively
            # and then inspect the cache's _available attribute which the wrapper sets.
            try:
                # Some cache implementations swallow exceptions already; we still call to force
                # an attempt to connect / import the redis package.
                cache._ensure_client()
            except Exception:
                # _ensure_client may log; continue to inspect _available
                pass

            # If cache._available is True the cache believes it's connected.
            if getattr(cache, "_available", False):
                return {"status": "ok", "details": f"connected to Redis ({config.REDIS_URL})"}
            else:
                # Not connected — treat as fail for readiness
                return {"status": "fail", "error": "redis unavailable or not configured"}
        except Exception as exc:
            logger.exception("Redis health check failed: %s", exc)
            return {"status": "fail", "error": str(exc)}

    try:
        result = await asyncio.wait_for(asyncio.to_thread(_sync_check), timeout=timeout)
        return result
    except asyncio.TimeoutError:
        logger.warning("Redis health check timed out after %.3fs", timeout)
        return {"status": "fail", "error": f"timeout after {timeout}s"}
    except Exception as exc:
        logger.exception("Unexpected exception in check_redis: %s", exc)
        return {"status": "fail", "error": str(exc)}


async def check_kafka(timeout: float) -> Dict[str, Any]:
    """Perform a minimal TCP connect to the first Kafka bootstrap broker.

    This is intentionally lightweight: we do not instantiate a Kafka client nor request
    metadata (which could be heavier). A successful TCP connect to host:port indicates
    the broker endpoint is reachable from the container.
    """
    try:
        # Read configured bootstrap servers
        servers = config.KAFKA_BOOTSTRAP_SERVERS or []
        if not servers:
            # No bootstrap servers configured — report not-configured (treat as fail for readiness)
            return {"status": "fail", "error": "kafka bootstrap servers not configured"}

        # Expect entries like host:port; pick the first one
        first = servers[0]
        # Basic parsing: split on last ':' to allow IPv6/hostnames if present; default port 9092
        host = first
        port = 9092
        if ":" in first:
            parts = first.rsplit(":", 1)
            host = parts[0]
            try:
                port = int(parts[1])
            except Exception:
                port = 9092

        # Use asyncio.open_connection with per-probe timeout to attempt TCP handshake
        try:
            coro = asyncio.open_connection(host=host, port=port)
            reader, writer = await asyncio.wait_for(coro, timeout=timeout)
            # Immediately close the connection; we only needed to verify connectivity
            try:
                writer.close()
                # In Python 3.7/3.8 writer.wait_closed may not be present; try/except defensively
                if hasattr(writer, "wait_closed"):
                    await writer.wait_closed()
            except Exception:
                # Non-fatal if close fails — we already tested connectivity
                logger.debug("Kafka probe: error while closing test connection to %s:%s", host, port)
            return {"status": "ok", "details": f"tcp connect to {host}:{port}"}
        except asyncio.TimeoutError:
            logger.warning("Kafka health check timed out connecting to %s:%s after %.3fs", host, port, timeout)
            return {"status": "fail", "error": f"timeout after {timeout}s"}
        except Exception as exc:
            logger.exception("Kafka health check connection failed to %s:%s: %s", host, port, exc)
            return {"status": "fail", "error": str(exc)}

    except Exception as exc:
        logger.exception("Unexpected exception in check_kafka: %s", exc)
        return {"status": "fail", "error": str(exc)}


# ----------------------------- Readiness orchestration -----------------------------

async def readiness_report(timeout_per_check: Optional[float] = None) -> Dict[str, Any]:
    """Run each dependency probe concurrently with per-probe timeouts and return a structured report.

    Args:
      timeout_per_check: per-probe timeout in seconds (defaults to config.HEALTH_CHECK_TIMEOUT_SECONDS)

    Returns:
      A dict containing overall status, uptime_seconds and a 'checks' dict with per-dependency results.
    """
    if timeout_per_check is None:
        timeout_per_check = config.HEALTH_CHECK_TIMEOUT_SECONDS

    # Kick off probes in parallel and allow them to return their dict results. Each probe already
    # handles its own per-probe timeout and returns a structured dict rather than raising.
    # We still wrap the whole gather with a small overall timeout in the calling endpoint to
    # ensure the HTTP handler remains responsive. Here we just start the tasks.
    tasks = {
        "postgres": asyncio.create_task(check_postgres(timeout_per_check)),
        "redis": asyncio.create_task(check_redis(timeout_per_check)),
        "kafka": asyncio.create_task(check_kafka(timeout_per_check)),
    }

    # Wait for all tasks to complete, but do not let unhandled exceptions escape this function.
    checks: Dict[str, Any] = {}

    # Gather results while capturing exceptions per-task (though our checks return dicts on failure)
    for name, task in tasks.items():
        try:
            res = await task
            # normalize shape: ensure there's a 'status' key
            if not isinstance(res, dict):
                checks[name] = {"status": "fail", "error": "unexpected probe result"}
            else:
                checks[name] = res
        except Exception as exc:
            # Should be rare because probes catch and return structured dicts, but be defensive
            logger.exception("Probe %s raised unexpected exception: %s", name, exc)
            checks[name] = {"status": "fail", "error": str(exc)}

    # Determine overall readiness: all deps must be ok
    overall_status = "ok" if all((v.get("status") == "ok") for v in checks.values()) else "unready"

    return {
        "status": overall_status,
        "uptime_seconds": int(time.time() - _started_at),
        "checks": checks,
    }


# ----------------------------- HTTP endpoints -----------------------------

@router.get("/health")
async def health(request: Request):
    """Liveness endpoint: indicates the process is running and returns uptime.

    This endpoint intentionally avoids probing external dependencies to remain cheap
    and safe for frequent liveness checks from orchestration systems.
    """
    # Try to capture incoming correlation id in logs for observability but do not modify context if not present
    header_name = config.CORRELATION_ID_HEADER
    incoming = request.headers.get(header_name) or request.headers.get(header_name.lower())
    if incoming:
        # Set for the duration of this request so the JSON logs include it
        set_correlation_id(incoming)

    try:
        return {
            "status": "ok",
            "uptime_seconds": int(time.time() - _started_at),
            "service": config.SERVICE_NAME,
        }
    finally:
        if incoming:
            clear_correlation_id()


@router.get("/ready")
async def ready(request: Request):
    """Readiness endpoint: probes critical dependencies (Postgres, Redis, Kafka) and returns a concise report.

    Behavior:
      - Performs per-probe timeouts (config.HEALTH_CHECK_TIMEOUT_SECONDS)
      - Enforces an overall deadline (config.HEALTH_CHECK_OVERALL_TIMEOUT_SECONDS) to keep the HTTP handler quick
      - Logs start and failure events including the correlation id when present
      - Returns HTTP 200 when all probes are OK, otherwise 503
    """
    header_name = config.CORRELATION_ID_HEADER
    incoming = request.headers.get(header_name) or request.headers.get(header_name.lower())
    if incoming:
        set_correlation_id(incoming)

    # Log the beginning of a readiness check; include correlation id implicitly via logging filter
    logger.info("Starting readiness check (per-probe timeout=%.3fs)", config.HEALTH_CHECK_TIMEOUT_SECONDS)

    try:
        try:
            # Wrap the whole readiness run in an overall timeout to bound handler latency
            report = await asyncio.wait_for(readiness_report(timeout_per_check=config.HEALTH_CHECK_TIMEOUT_SECONDS), timeout=config.HEALTH_CHECK_OVERALL_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            # Entire readiness operation exceeded overall deadline — mark unready and include a helpful message
            logger.warning("Readiness report overall timeout after %.3fs", config.HEALTH_CHECK_OVERALL_TIMEOUT_SECONDS)
            report = {
                "status": "unready",
                "uptime_seconds": int(time.time() - _started_at),
                "checks": {},
                "error": f"overall readiness timeout after {config.HEALTH_CHECK_OVERALL_TIMEOUT_SECONDS}s",
            }

        # Decide HTTP status code based on overall status
        if report.get("status") == "ok":
            return report
        else:
            # Use 503 Service Unavailable when any dependency is unhealthy
            raise HTTPException(status_code=503, detail=report)
    finally:
        if incoming:
            clear_correlation_id()

