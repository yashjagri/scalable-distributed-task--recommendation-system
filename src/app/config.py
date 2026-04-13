# Simple environment-based configuration helpers for the ingest service.
# Using a central module makes it easy to document defaults and to mock values in tests.
import os
from typing import List


def _split_bootstrap_servers(raw: str) -> List[str]:
    # Accept comma separated list and strip whitespace
    return [s.strip() for s in raw.split(",") if s.strip()]


# Kafka bootstrap servers. Default points to a local broker for development.
KAFKA_BOOTSTRAP_SERVERS = _split_bootstrap_servers(os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
# Kafka topic to publish events to
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")
# Kafka client id (helps identify producer in broker logs/metrics)
KAFKA_CLIENT_ID = os.getenv("KAFKA_CLIENT_ID", "event-ingest-producer")
# -- New consumer/worker configuration values added below --
# Kafka consumer group id. Worker(s) using the same group will share partitions.
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "event-processor-group")
# How many messages (unique user/item aggregates) to batch before flushing to DB.
KAFKA_BATCH_SIZE = int(os.getenv("KAFKA_BATCH_SIZE", "100"))
# Maximum time in seconds to wait before flushing a partially filled batch.
KAFKA_BATCH_INTERVAL_SECONDS = float(os.getenv("KAFKA_BATCH_INTERVAL_SECONDS", "2"))
# How many attempts the worker will try to persist a batch on transient DB errors.
KAFKA_DB_RETRY_ATTEMPTS = int(os.getenv("KAFKA_DB_RETRY_ATTEMPTS", "5"))
# Base backoff seconds between DB retry attempts (exponential backoff multiplied by attempt index)
KAFKA_DB_RETRY_BACKOFF_SECONDS = float(os.getenv("KAFKA_DB_RETRY_BACKOFF_SECONDS", "0.5"))

# Number of attempts we'll try producing before returning 503
PRODUCER_MAX_RETRIES = int(os.getenv("PRODUCER_MAX_RETRIES", "3"))
# Base backoff between retries in seconds (exponential backoff multiplier applied)
PRODUCER_RETRY_BACKOFF_SECONDS = float(os.getenv("PRODUCER_RETRY_BACKOFF_SECONDS", "0.2"))
# Time in seconds to wait for the producer.start() / send_and_wait operations before timing out.
# aiokafka methods may raise KafkaTimeoutError; this value is a sensible default for local dev.
PRODUCER_OPERATION_TIMEOUT_SECONDS = float(os.getenv("PRODUCER_OPERATION_TIMEOUT_SECONDS", "10"))


# -----------------------------------------------------------------------------
# Redis caching configuration (added for Step 5: cache-aside for recommendations)
# -----------------------------------------------------------------------------
# URL used to connect to Redis. Default expects a local Redis instance. In tests we
# avoid requiring Redis to be available by making the cache wrapper handle import
# and connection errors gracefully.
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# TTL in seconds for cached recommendation payloads. Short TTL reduces staleness
# but increases write frequency. Default 60s is a reasonable trade-off for many
# apps where recommendations are eventually consistent and can tolerate slight
# staleness. Adjust via env var as needed.
REDIS_TTL_SECONDS = int(os.getenv("REDIS_TTL_SECONDS", "60"))

# Optional: allow configuring a small connection pool size via env var if desired.
REDIS_MAX_CONNECTIONS = int(os.getenv("REDIS_MAX_CONNECTIONS", "10"))


# -----------------------------------------------------------------------------
# Logging & Observability defaults (Step 7 additions)
# -----------------------------------------------------------------------------
# Default structured log level. Can be overridden via environment variable.
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
# Default service name. Individual runtimes can override at startup if the same
# codebase runs multiple components (e.g., 'ingest-api', 'processor-worker').
SERVICE_NAME = os.getenv("SERVICE_NAME", "unknown-service")
# Correlation header name used across services
CORRELATION_ID_HEADER = os.getenv("CORRELATION_ID_HEADER", "X-Correlation-ID")


# ----------------------------- Health check knobs -----------------------------
# Per-dependency timeout (seconds) for health probes. Keep small so probes are fast
# and safe for frequent orchestration checks. Default 1.0s per probe.
HEALTH_CHECK_TIMEOUT_SECONDS = float(os.getenv("HEALTH_CHECK_TIMEOUT_SECONDS", "1.0"))
# Overall readiness deadline for the entire readiness handler. This bounds total latency
# even if multiple probes are delayed. Default 2.0s is a conservative small value.
HEALTH_CHECK_OVERALL_TIMEOUT_SECONDS = float(os.getenv("HEALTH_CHECK_OVERALL_TIMEOUT_SECONDS", "2.0"))


# ----------------------------- S3 snapshot defaults -----------------------------
# Optional S3 bucket used by snapshot export if not specified via CLI / API payload.
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
# Optional AWS region for S3 client. boto3 will also consult the usual env / config chain.
AWS_REGION = os.getenv("AWS_REGION")
# Default S3 key prefix to place snapshots under (e.g., "snapshots/recommendations")
SNAPSHOT_S3_PREFIX = os.getenv("SNAPSHOT_S3_PREFIX")
