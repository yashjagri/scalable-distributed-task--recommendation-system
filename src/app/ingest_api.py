# FastAPI-based Event Ingest API that validates, enriches and publishes events to Kafka.
#
# Key features implemented with detailed inline comments:
# - POST /events to receive events (view/click/action)
# - Pydantic validation via src.app.schemas.EventIn
# - Server-side enrichment with ingest_ts and a generated UUID event_id (if missing)
# - Async Kafka publishing using aiokafka.AIOKafkaProducer with acks=all
# - Simple retry logic for transient produce errors
# - Graceful startup/shutdown: start producer on app startup, flush & stop on shutdown
# - GET /health to check producer readiness
# - Structured JSON logging and per-request correlation id propagation (Step 7)

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime
from uuid import uuid4

from fastapi import FastAPI, HTTPException, status, Request
from fastapi.responses import JSONResponse
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from . import config
from . import schemas

# Import and mount the recommendations router so the recommendations endpoint is reachable
# on the same FastAPI app instance as the ingest API. Doing this here ensures a single
# app object (uvicorn entrypoint) exposes both ingest and recommendations endpoints.
from .recommendations_api import router as recommendations_router

# Import new logging setup utilities for structured logs & correlation-id handling
from .logging_setup import configure_logging, get_logger, set_correlation_id, clear_correlation_id, get_correlation_id


# Create FastAPI app instance that can be run with:
# uvicorn src.app.ingest_api:app --reload
app = FastAPI(title="Event Ingest API")

# Include recommendations router under root paths (routes defined are absolute)
# This registers GET /users/{user_id}/recommendations on the main app.
app.include_router(recommendations_router)

# Configure structured logging for this service at import/startup time using values from config.
# We call configure_logging here to ensure any logs emitted by startup hooks also use structured format.
configure_logging(service_name=config.SERVICE_NAME or "ingest-api", level=config.LOG_LEVEL)

# Module-level logger. Use get_logger so our structured formatter/filter responsibilities are honored.
logger = get_logger("app.ingest_api")


# ------------------------------------------------------------------
# Middleware: extract or generate correlation id for each incoming request
# ------------------------------------------------------------------
@app.middleware("http")
async def add_correlation_id_middleware(request: Request, call_next):
    """Middleware that ensures every request has a correlation id available in logs.

    Behavior:
      - If client provides the header X-Correlation-ID (case-insensitive), use it.
      - Otherwise generate a new UUID4 string.
      - Make it available via the logging context (contextvar) for the duration of the request.
      - Add the header to the response so callers can see/propagate it.
    """
    # Read header (FastAPI/Starlette headers are case-insensitive)
    header_name = config.CORRELATION_ID_HEADER
    incoming = request.headers.get(header_name) or request.headers.get(header_name.lower())
    if incoming:
        correlation_id = incoming
    else:
        correlation_id = str(uuid4())

    # Set in contextvar so any code (including awaited code) can pick it up
    set_correlation_id(correlation_id)

    try:
        # Proceed to request handler
        response = await call_next(request)
        # Ensure correlation header is set on response so clients can correlate
        response.headers[header_name] = correlation_id
        return response
    finally:
        # Clear the correlation id to avoid leaking it to unrelated requests/tasks
        clear_correlation_id()


# --- Helper utilities ---
async def _start_producer() -> AIOKafkaProducer:
    """Create and start an AIOKafkaProducer using configuration in src.app.config.

    We configure acks='all' which ensures the broker will replicate to all in-sync replicas
    before acknowledging the produce call. This favors durability. We don't set a high-level
    "retries" param on the producer itself here because we implement a small retry loop
    around send_and_wait to allow exponential backoff and clearer logging.
    """

    # AIOKafkaProducer expects bootstrap_servers as list of host:port strings.
    producer = AIOKafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        client_id=config.KAFKA_CLIENT_ID,
        acks="all",
    )

    # Start the background producer (establishes connections to brokers).
    # This may raise if the broker is unreachable; callers should handle and log.
    await producer.start()
    return producer


async def _stop_producer(producer: AIOKafkaProducer) -> None:
    """Flush outstanding messages and stop the aiokafka producer cleanly.

    We call flush() before stop() to provide a best-effort guarantee that buffered
    messages are sent to the broker. stop() will also flush by default but the explicit
    flush makes intent clear.
    """
    try:
        # Ensure outstanding queued messages are produced
        await producer.flush()
    except Exception as exc:
        # Use structured logging; correlation_id may or may not be set here.
        logger.exception("Exception while flushing producer during shutdown: %s", exc)
    try:
        await producer.stop()
    except Exception as exc:
        # Log but don't raise from shutdown handler
        logger.exception("Exception while stopping producer during shutdown: %s", exc)


# --- FastAPI lifecycle events ---
@app.on_event("startup")
async def startup_event():
    """FastAPI startup handler: initialize and start the Kafka producer.

    We store the producer and a readiness flag on app.state for handlers to reference.
    If the producer fails to start, we set producer_ready = False so /health can reflect that.
    """
    # Ensure logging configuration is set (helpful if SERVICE_NAME is overridden via env before startup)
    configure_logging(service_name=config.SERVICE_NAME or "ingest-api", level=config.LOG_LEVEL)

    # Initialize state placeholders
    app.state.producer = None
    app.state.producer_ready = False

    try:
        logger.info("Starting Kafka producer (bootstrap_servers=%s, topic=%s)", config.KAFKA_BOOTSTRAP_SERVERS, config.KAFKA_TOPIC)
        producer = await _start_producer()
        app.state.producer = producer
        app.state.producer_ready = True
        logger.info("Kafka producer started and ready")
    except Exception:
        # If starting the producer fails (e.g., broker unreachable), record it and log the error.
        app.state.producer = None
        app.state.producer_ready = False
        logger.exception("Failed to start Kafka producer on startup. Producer readiness set to False.")


@app.on_event("shutdown")
async def shutdown_event():
    """FastAPI shutdown handler: flush and stop the Kafka producer cleanly.

    This ensures in-flight messages are not silently dropped when the service exits.
    """
    producer = getattr(app.state, "producer", None)
    if producer is not None:
        logger.info("Shutting down Kafka producer...")
        await _stop_producer(producer)
        app.state.producer = None
        app.state.producer_ready = False
        logger.info("Kafka producer shut down")


# --- Health endpoint ---
@app.get("/health")
async def health():
    """Return producer readiness and a short status.

    This is a lightweight liveness/readiness endpoint that can be used by orchestrators.
    """
    ready = getattr(app.state, "producer_ready", False)
    status_text = "ok" if ready else "degraded"
    return {"status": status_text, "producer_ready": ready}


# --- Main ingestion endpoint ---
@app.post("/events", response_model=schemas.EventOut, status_code=status.HTTP_202_ACCEPTED)
async def ingest_event(event_in: schemas.EventIn, request: Request):
    """Accept an event, validate & normalize it, enrich with server metadata, and publish to Kafka.

    Behavior highlights:
    - Uses server-generated ingest_ts and a server-side event_id when missing.
    - Uses event_id as the Kafka message key (utf-8) to aid deduplication & partitioning.
    - Performs a small retry loop for transient Kafka errors before returning 503.
    - Returns HTTP 202 with the event_id on success.
    """

    # Ensure producer is available and ready; otherwise return 503 so clients can retry later.
    producer: AIOKafkaProducer = getattr(app.state, "producer", None)
    if producer is None or not getattr(app.state, "producer_ready", False):
        # Not ready to accept events
        logger.error("Producer not ready when receiving event: producer_ready=%s", getattr(app.state, "producer_ready", False))
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Event ingest not available: producer not ready")

    # Obtain correlation id from contextvar (middleware sets it). If missing for some reason, generate one.
    correlation_id = get_correlation_id() or str(uuid4())

    # Ensure event_id exists, generate if missing. Returnable to client for idempotency.
    if event_in.event_id is None:
        # Generate UUID v4 and use canonical string representation
        event_id_str = str(uuid4())
    else:
        # Convert provided UUID to string (Pydantic ensures it's a UUID instance)
        event_id_str = str(event_in.event_id)

    # Enrich event with server-side metadata
    ingest_ts = datetime.utcnow().isoformat() + "Z"

    # Prepare canonical payload to produce to Kafka. Use dictionary to avoid Pydantic/JSON surprises.
    enriched = {
        "event_id": event_id_str,
        "user_id": event_in.user_id,  # validators in EventIn normalized this to str
        "item_id": event_in.item_id,  # normalized to str
        "event_type": event_in.event_type.value if hasattr(event_in.event_type, "value") else str(event_in.event_type),
        "metadata": event_in.metadata or {},
        "ingest_ts": ingest_ts,
    }

    # Serialize to JSON bytes for Kafka message value
    try:
        message_bytes = json.dumps(enriched, ensure_ascii=False).encode("utf-8")
    except Exception as exc:
        # Serialization failed -> bad request / invalid metadata types
        logger.exception("Failed to serialize enriched event for event_id=%s: %s", event_id_str, exc, extra={"correlation_id": correlation_id})
        # 422 Unprocessable Entity would usually be used for validation errors, but FastAPI/Pydantic
        # will typically catch invalid input earlier. Here we treat serialization problems as 400.
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Failed to serialize event metadata: {exc}")

    # Use event_id as the Kafka message key to support idempotency/deduplication downstream.
    key_bytes = event_id_str.encode("utf-8")

    # Prepare Kafka headers; many Kafka clients support headers as list of (key, bytes) tuples.
    # We prefer headers because they don't pollute payload schema, but we fall back to adding
'to payload if the producer implementation does not accept headers.
    header_key = config.CORRELATION_ID_HEADER
    kafka_headers = [(header_key, correlation_id.encode("utf-8"))]

    # Publish to Kafka with retries for transient errors.
    last_exception = None
    for attempt in range(1, config.PRODUCER_MAX_RETRIES + 1):
        try:
            # Attempt to send using headers first. aiokafka's send_and_wait accepts a headers= param
            # in modern versions. If not supported, this may raise TypeError and we fallback.
            try:
                record_metadata = await producer.send_and_wait(
                    config.KAFKA_TOPIC,
                    value=message_bytes,
                    key=key_bytes,
                    headers=kafka_headers,
                    timeout=config.PRODUCER_OPERATION_TIMEOUT_SECONDS,
                )
            except TypeError:
                # Fallback: producer doesn't support headers argument. Attach correlation id to payload.
                enriched["correlation_id"] = correlation_id
                message_bytes = json.dumps(enriched, ensure_ascii=False).encode("utf-8")
                record_metadata = await producer.send_and_wait(
                    config.KAFKA_TOPIC,
                    value=message_bytes,
                    key=key_bytes,
                    timeout=config.PRODUCER_OPERATION_TIMEOUT_SECONDS,
                )

            # Log success including topic/partition/offset information when available
            try:
                # record_metadata can provide topic, partition, offset attributes
                topic = getattr(record_metadata, "topic", config.KAFKA_TOPIC)
                partition = getattr(record_metadata, "partition", None)
                offset = getattr(record_metadata, "offset", None)
                logger.info(
                    "Produced event_id=%s to topic=%s partition=%s offset=%s",
                    event_id_str,
                    topic,
                    partition,
                    offset,
                    extra={"user_id": event_in.user_id, "event_type": event_in.event_type, "partition": partition, "offset": offset},
                )
            except Exception:
                # If introspection fails, still consider it success
                logger.info("Produced event_id=%s to topic=%s (metadata not available)", event_id_str, config.KAFKA_TOPIC)

            # Successful produce -> return 202 Accepted with event_id for client idempotency.
            # Include the correlation id in the response headers; the middleware already sets it but double
            # ensure in case the response was created here.
            response = JSONResponse(status_code=status.HTTP_202_ACCEPTED, content={"event_id": event_id_str, "status": "accepted"})
            response.headers[header_key] = correlation_id
            return response

        except KafkaError as exc:
            # KafkaError covers a wide set of transient and permanent errors from aiokafka.
            last_exception = exc
            logger.warning(
                "KafkaError while producing event_id=%s (attempt %s/%s): %s",
                event_id_str,
                attempt,
                config.PRODUCER_MAX_RETRIES,
                exc,
                extra={"correlation_id": correlation_id, "event_id": event_id_str},
            )

            # If this was the last attempt, break and return 503 below
            if attempt == config.PRODUCER_MAX_RETRIES:
                break

            # Exponential backoff before next attempt
            backoff = config.PRODUCER_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
            await asyncio.sleep(backoff)

        except asyncio.TimeoutError as exc:
            # Timeout while waiting for broker ack. Treat as transient and retry similarly.
            last_exception = exc
            logger.warning(
                "Timeout while producing event_id=%s (attempt %s/%s): %s",
                event_id_str,
                attempt,
                config.PRODUCER_MAX_RETRIES,
                exc,
                extra={"correlation_id": correlation_id, "event_id": event_id_str},
            )
            if attempt == config.PRODUCER_MAX_RETRIES:
                break
            backoff = config.PRODUCER_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
            await asyncio.sleep(backoff)

        except Exception as exc:
            # Unexpected exceptions are logged and we don't retry (fail fast) unless desired.
            logger.exception("Unexpected error while producing event_id=%s: %s", event_id_str, exc, extra={"correlation_id": correlation_id})
            last_exception = exc
            # Break to return a 503 with the observed error
            break

    # If we reach here, all retries exhausted or a non-retriable error occurred. Return 503 Service Unavailable.
    logger.error(
        "Failed to produce event_id=%s after %s attempts. Last exception: %s",
        event_id_str,
        config.PRODUCER_MAX_RETRIES,
        last_exception,
        extra={"correlation_id": correlation_id},
    )
    raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Failed to publish event to Kafka; please retry later")
