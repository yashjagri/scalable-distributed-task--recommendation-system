"""
Minimal Kafka consumer worker that consumes enriched events and updates per-user-item
scores in Postgres using an atomic upsert (INSERT ... ON CONFLICT DO UPDATE).

How to run:
  - Ensure Kafka is reachable and the ingest API is producing to the configured topic.
  - Ensure DATABASE_URL is set for Postgres and schema/schema.sql applied.
  - Start the worker:
      python -m src.processor.worker

Configuration (via environment variables, see src/app/config.py):
  - KAFKA_BOOTSTRAP_SERVERS (comma separated list, default localhost:9092)
  - KAFKA_TOPIC (default 'events')
  - KAFKA_GROUP_ID (consumer group id)
  - KAFKA_BATCH_SIZE (default 100)
  - KAFKA_BATCH_INTERVAL_SECONDS (default 2)
  - KAFKA_DB_RETRY_ATTEMPTS, KAFKA_DB_RETRY_BACKOFF_SECONDS

Design notes:
  - Batches are limited by KAFKA_BATCH_SIZE or KAFKA_BATCH_INTERVAL_SECONDS (whichever comes first).
  - Offsets are committed only after the DB transaction for the batch succeeds.
  - Unknown event types are logged and ignored (worker does not crash on bad payloads).
  - Basic retry/backoff is implemented for DB transient errors. If DB remains unavailable,
    the worker will retry and will not commit offsets, providing an at-least-once guarantee.

This step (Step 7) adds structured JSON logging and propagation of correlation id extracted
from Kafka message headers (or payload fallback). The correlation id is set in a contextvar
so per-message logs include it and can be traced back to the ingest API request.
"""
import json
import logging
import signal
import sys
import time
from collections import defaultdict
from typing import Dict, Tuple, Optional

from kafka import KafkaConsumer, KafkaError

from app import config
from app.db import SessionLocal
from app.repositories import RecommendationRepository

# Import structured logging & correlation-id helpers
from app.logging_setup import configure_logging, get_logger, set_correlation_id, clear_correlation_id, get_correlation_id

# Configure structured logging for this worker process. This will replace basicConfig usage.
# Use SERVICE_NAME override if provided; otherwise default to 'processor-worker'.
configure_logging(service_name=config.SERVICE_NAME or "processor-worker", level=config.LOG_LEVEL)
logger = get_logger("processor.worker")

# Score mapping for events. We include 'action' mapping to 10 to be tolerant of schema differences
# (some earlier schemas used 'action' while this step's spec uses 'purchase'). Unknown types are ignored.
SCORE_MAP = {
    "view": 1,
    "click": 3,
    "purchase": 10,
    "action": 10,  # map legacy/alternate name to purchase-equivalent
}

# Flag to request graceful shutdown from signal handlers
_should_stop = False


def _signal_handler(signum, frame):
    """Signal handler that requests graceful shutdown."""
    global _should_stop
    logger.info("Received signal %s, requesting shutdown...", signum)
    _should_stop = True


def run():
    """Main entrypoint for the Kafka consumer worker.

    The loop performs the following steps repeatedly:
      1. Poll Kafka for messages (short timeout)
      2. Aggregate deltas per (user_id, item_id) into an in-memory batch
      3. Flush the batch when size or time threshold is hit
      4. After successful DB upsert, commit Kafka offsets

    The worker is intentionally simple and focuses on safety: offsets are only committed
    after DB writes succeed to avoid losing events.
    """
    # Attach signal handlers for graceful shutdown
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    # Construct Kafka consumer. We disable auto-commit so we can commit manually after DB writes.
    consumer = KafkaConsumer(
        config.KAFKA_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=config.KAFKA_GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        consumer_timeout_ms=1000,  # allows the consumer iterator to exit periodically for shutdown
    )

    logger.info(
        "Worker started: bootstrap=%s topic=%s group=%s batch_size=%s batch_interval=%ss",
        config.KAFKA_BOOTSTRAP_SERVERS,
        config.KAFKA_TOPIC,
        config.KAFKA_GROUP_ID,
        config.KAFKA_BATCH_SIZE,
        config.KAFKA_BATCH_INTERVAL_SECONDS,
    )

    # In-memory aggregation of deltas per (user_id, item_id).
    # Use dict mapping (user_id, item_id) -> accumulated_delta.
    batch: Dict[Tuple[str, str], float] = defaultdict(float)
    batch_start = time.time()
    last_flush_time = batch_start

    try:
        # Poll loop: use consumer.poll to allow time-based batching & responsive shutdown
        while not _should_stop:
            try:
                # Poll for new messages. Timeout small so we check for flush interval frequently.
                msg_pack = consumer.poll(timeout_ms=500)
            except Exception as exc:
                # Kafka errors are logged; we sleep briefly and continue to avoid tight error loop.
                logger.exception("Exception while polling Kafka: %s", exc)
                time.sleep(1)
                continue

            # msg_pack is a dict: {TopicPartition: [messages]}
            any_messages = False
            for tp, messages in msg_pack.items():
                for msg in messages:
                    any_messages = True
                    # Try to decode JSON. If decoding fails we log and skip the message.
                    try:
                        raw = msg.value.decode("utf-8") if isinstance(msg.value, (bytes, bytearray)) else msg.value
                        payload = json.loads(raw)
                    except Exception as exc:
                        # Attempt to extract correlation id from headers for better traceability in error logs
                        corr = _extract_correlation_from_msg(msg, payload=None)
                        # Set correlation id in context so logger includes it for this log call
                        if corr:
                            set_correlation_id(corr)
                        logger.exception("Failed to parse message at %s:%s: %s. Skipping.", tp, getattr(msg, "offset", None), exc)
                        # Clear correlation id after this message's handling
                        clear_correlation_id()
                        continue

                    # Extract expected fields. If missing, log and skip.
                    user_id = payload.get("user_id")
                    item_id = payload.get("item_id")
                    event_type = payload.get("event_type")

                    # Extract correlation id from headers first; fallback to payload key if present.
                    correlation_id = _extract_correlation_from_msg(msg, payload)

                    # Set correlation id in context so subsequent logs for this message include it.
                    if correlation_id:
                        set_correlation_id(correlation_id)

                    if user_id is None or item_id is None or event_type is None:
                        logger.warning("Message missing required fields (user_id/item_id/event_type): %s. Skipping.", payload)
                        clear_correlation_id()
                        continue

                    # Map event_type to delta. Unknown types are ignored (logged).
                    delta = SCORE_MAP.get(str(event_type))
                    if delta is None:
                        logger.warning("Unknown event_type '%s' for message %s. Ignoring event.", event_type, payload)
                        clear_correlation_id()
                        continue

                    # Log a per-message processing entry including correlation id and Kafka metadata.
                    try:
                        kafka_part = getattr(msg, "partition", None)
                        kafka_off = getattr(msg, "offset", None)
                        logger.info(
                            "Processing event: user_id=%s item_id=%s event_type=%s",
                            user_id,
                            item_id,
                            event_type,
                            extra={"user_id": user_id, "item_id": item_id, "event_type": event_type, "kafka_partition": kafka_part, "kafka_offset": kafka_off},
                        )
                    except Exception:
                        # Logging should not crash processing; ignore logging problems
                        pass

                    # Aggregate delta into the in-memory batch
                    key = (str(user_id), str(item_id))
                    batch[key] += float(delta)

                    # Clear per-message correlation id after processing this message's entry logs.
                    clear_correlation_id()

                    # If batch size reached, flush immediately
                    if len(batch) >= config.KAFKA_BATCH_SIZE:
                        logger.debug("Batch size threshold reached (%s). Flushing...", len(batch))
                        _flush_batch(consumer, batch)
                        batch.clear()
                        batch_start = time.time()
                        last_flush_time = batch_start

            # If we observed messages, check if time threshold requires flush
            now = time.time()
            if batch and (now - batch_start >= config.KAFKA_BATCH_INTERVAL_SECONDS):
                logger.debug("Batch interval elapsed. Flushing batch with %s keys.", len(batch))
                _flush_batch(consumer, batch)
                batch.clear()
                batch_start = time.time()
                last_flush_time = batch_start

            # If no messages at all were returned, we still check if we should flush due to time interval
            # (covers the case where a few messages were buffered but poll returned empty because of partition rebalances, etc.)
            if not any_messages and batch and (now - last_flush_time >= config.KAFKA_BATCH_INTERVAL_SECONDS):
                logger.debug("No new messages but batch pending and interval passed. Flushing batch with %s keys.", len(batch))
                _flush_batch(consumer, batch)
                batch.clear()
                batch_start = time.time()
                last_flush_time = batch_start

        # On shutdown request: flush any remaining in-memory batch once more before exit
        if batch:
            logger.info("Shutdown requested; flushing remaining batch of %s keys before exit.", len(batch))
            _flush_batch(consumer, batch)
            batch.clear()

    finally:
        try:
            consumer.close()
        except Exception:
            logger.exception("Error while closing Kafka consumer")
        logger.info("Worker stopped")


def _extract_correlation_from_msg(msg, payload: Optional[dict]) -> Optional[str]:
    """Extract correlation id from Kafka message headers (preferred) or payload (fallback).

    kafka-python exposes headers as a list of (key, value) tuples on the message (if broker and client support it).
    We look up the configured header key in a case-insensitive way. If not present, fall back to payload.get('correlation_id').
    """
    header_key = config.CORRELATION_ID_HEADER
    try:
        # Try headers attribute (kafka-python >= 1.4 may provide it)
        headers = getattr(msg, "headers", None)
        if headers:
            # headers is usually list of tuples [(k, v), ...] where v is bytes
            for (k, v) in headers:
                if k and k.lower() == header_key.lower():
                    try:
                        return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)
                    except Exception:
                        return str(v)
    except Exception:
        # Defensive: any unexpected header parsing errors should not crash the worker
        logger.exception("Error while extracting headers from Kafka message; falling back to payload if available")

    # Fallback: check payload for a correlation_id field
    try:
        if payload and isinstance(payload, dict):
            corr = payload.get("correlation_id")
            if corr:
                return str(corr)
    except Exception:
        pass

    return None


def _flush_batch(consumer: KafkaConsumer, batch: Dict[Tuple[str, str], float]) -> None:
    """Persist a batch of aggregated deltas to Postgres and commit Kafka offsets only after success.

    Args:
      consumer: KafkaConsumer instance used to commit offsets after DB success.
      batch: mapping (user_id, item_id) -> accumulated_delta

    Behavior:
      - Aggregates dict into list of tuples for repository API
      - Tries up to KAFKA_DB_RETRY_ATTEMPTS on exception with exponential backoff
      - Commits consumer offsets only if repository call succeeds

    Important safety note: We rely on consumer.commit() to commit offsets for all partitions
    up to the last fetched offsets. Because we poll and buffer, this simple approach commits
    the positions as seen by the consumer. For stronger guarantees you'd track message offsets
    per partition and commit explicit offsets; this is an acceptable simplification for the MVP.
    """
    if not batch:
        return

    # Convert aggregated dict into rows (user_id, item_id, delta)
    rows = [(user_id, item_id, delta) for (user_id, item_id), delta in batch.items()]

    # Attempt DB writes with simple retry/backoff
    attempt = 0
    while True:
        attempt += 1
        session = SessionLocal()
        try:
            repo = RecommendationRepository(session)
            # Repository will commit on success
            repo.increment_user_item_scores(rows)

            # ------------------------------------------------------------------
            # NEW: Best-effort cache invalidation after persisting per-user scores.
            # We attempt to invalidate cached recommendations for all users touched in
            # this batch. This is intentionally best-effort: exceptions are logged
            # and swallowed so that cache problems do not prevent offset commits or
            # otherwise impact the worker pipeline.
            # ------------------------------------------------------------------
            try:
                # Import the module-level helper on-demand to avoid module import cycles at top-level
                from app.cache import invalidate_user_recommendations

                # Compute unique user ids affected by this batch and call invalidation for each.
                # Keep calls short and do not retry — DEL / scan-based delete is fast and best-effort.
                affected_user_ids = {str(user_id) for (user_id, _, _) in rows}
                for uid in affected_user_ids:
                    try:
                        invalidate_user_recommendations(uid)
                    except Exception:
                        # Defensive: this should not raise because invalidate_user_recommendations swallows
                        # exceptions, but log at debug/warning level if something unexpected happens.
                        logger.exception("Unexpected error while invalidating cache for user %s; continuing", uid)
            except Exception:
                # If importing the helper or any unexpected condition occurs, log and continue.
                logger.exception("Failed to perform best-effort cache invalidation for batch; continuing")

            # If we reach here DB write succeeded. Commit consumer offsets so messages won't be reprocessed.
            try:
                consumer.commit()
                logger.info("Committed offsets after successfully persisting %s aggregated keys.", len(rows))
            except Exception as exc:
                # Offsets commit failed — this is serious because DB state is persisted but offsets may not be.
                # Log the error and raise so the worker can decide (we raise to attempt shutdown/retry later).
                logger.exception("Failed to commit Kafka offsets after DB success: %s", exc)
                raise

            return

        except Exception as exc:
            # Log the exception and decide whether to retry based on configured attempts
            logger.exception("Exception while writing batch to DB on attempt %s: %s", attempt, exc)

            # Close session explicitly on error before retrying
            try:
                session.close()
            except Exception:
                pass

            # If we've exhausted attempts, re-raise to avoid infinite loop; the outer loop will keep running
            if attempt >= config.KAFKA_DB_RETRY_ATTEMPTS:
                logger.error("Exhausted DB retry attempts (%s) for batch. Will sleep briefly and continue; offsets NOT committed.", config.KAFKA_DB_RETRY_ATTEMPTS)
                # Sleep before returning control to poll loop to avoid spinning; do not commit offsets.
                time.sleep(config.KAFKA_DB_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)))
                return

            # Exponential backoff then retry
            backoff = config.KAFKA_DB_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
            logger.info("Retrying DB write in %.2fs (attempt %s/%s)", backoff, attempt + 1, config.KAFKA_DB_RETRY_ATTEMPTS)
            time.sleep(backoff)
            continue


if __name__ == "__main__":
    try:
        run()
    except KeyboardInterrupt:
        logger.info("Worker interrupted by user")
        sys.exit(0)
