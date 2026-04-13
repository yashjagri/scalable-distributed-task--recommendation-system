"""
Simple cache wrapper for Redis that isolates infrastructure concerns from business logic.

Design goals and behaviors:
- Provide a minimal API focused on storing/retrieving JSON-serializable strings (get/set).
- Implement cache-aside friendly operations (get -> str|None, set(key, value, ttl_seconds)).
- Fail open: if Redis is unavailable or any Redis operation errors, do not raise; instead
  return None on get and no-op on set while logging the error. This ensures core functionality
  (serving recommendations from Postgres) is not impacted by cache failures.
- Lazily import and initialize the redis client to avoid hard dependency in unit tests. If
  the redis package is not installed or Redis is unreachable, the wrapper will log and
  behave as a disabled cache.

Notes:
- We use the synchronous redis client (redis.Redis) to keep the existing API handlers
  synchronous. The project currently exposes synchronous endpoints and repositories.
- If you prefer async endpoints in the future, replace implementation with redis.asyncio
  and update service/api handlers accordingly.
"""
from __future__ import annotations

import logging
from typing import Optional
from uuid import UUID

from . import config

logger = logging.getLogger("app.cache")


class RedisCache:
    """A small sync wrapper around redis.Redis that is defensive and fails open.

    Methods are intentionally simple: get returns Optional[str], set accepts str and ttl.
    The wrapper swallows Redis-related exceptions and logs them to avoid impacting API flow.

    We add two new helper capabilities here to support best-effort invalidation:
    - invalidate_user_recommendations(user_id): remove all per-user recommendation cache keys
      using a simple key pattern scan (safe & best-effort).
    - mark_user_dirty(user_id, ttl_seconds): set a short-lived dirty marker that services
      could inspect to bypass cached entries (not required for DEL-based approach but provided
      as a utility if desired later).
    """

    def __init__(self, url: str = None, max_connections: int | None = None):
        # Accept URL and optional pool sizing. We delay import/connection to the first operation
        # so unit tests that do not exercise cache do not require redis to be installed or a
        # running Redis instance.
        self._url = url or config.REDIS_URL
        self._max_connections = max_connections or config.REDIS_MAX_CONNECTIONS
        self._client = None
        self._available = None  # None means undetermined, bool indicates whether we have a usable client

    def _ensure_client(self):
        """Lazily import and create the Redis client. Sets self._available to False on failure.

        We intentionally catch ImportError and other exceptions here so importing this module
        is safe in environments without redis package or without a running Redis server.
        """
        if self._available is True:
            return
        if self._available is False:
            # We previously attempted to initialize and failed; avoid repeated noisy attempts.
            return

        try:
            # Import here so library is optional for test runs that mock the cache.
            import redis

            # Create a connection pool with a bounded number of connections to avoid
            # surprising resource usage in high throughput environments.
            pool = None
            try:
                # redis.from_url will create a client and pool for us.
                self._client = redis.from_url(self._url, decode_responses=True, max_connections=self._max_connections)
            except TypeError:
                # Older versions of redis may not accept max_connections directly in from_url; fallback
                self._client = redis.from_url(self._url, decode_responses=True)

            # Optionally do a quick ping to validate connection. If ping fails we'll mark unavailable.
            try:
                # Some Redis deployments are protected behind firewalls; a failing ping should not
                # break the app, so catch and mark unavailable.
                self._client.ping()
                self._available = True
                logger.info("RedisCache: connected to Redis at %s", self._url)
            except Exception as exc:
                logger.exception("RedisCache: ping to Redis failed; cache will be disabled: %s", exc)
                self._available = False
                self._client = None
        except ImportError:
            logger.warning("Redis package not installed; Redis cache disabled. To enable, install 'redis' package.")
            self._available = False
        except Exception as exc:
            # Catch-all to defend against other initialization failures
            logger.exception("RedisCache initialization failed; cache will be disabled: %s", exc)
            self._available = False

    def get(self, key: str) -> Optional[str]:
        """Return the stored string for `key` or None if missing/unavailable.

        Any Redis-related exception is logged and returns None (treated as a cache miss).
        """
        # Ensure client is initialized (lazily)
        try:
            self._ensure_client()
            if not self._available or self._client is None:
                return None

            try:
                value = self._client.get(key)
                return value
            except Exception:
                # Log and treat as miss. We don't want Redis issues to surface as 500s.
                logger.exception("RedisCache GET failed for key=%s; treating as cache miss", key)
                return None
        except Exception:
            # Defensive catch: if _ensure_client raises unexpectedly, log and treat as miss
            logger.exception("Unexpected error in RedisCache.get for key=%s; treating as cache miss", key)
            return None

    def set(self, key: str, value: str, ttl_seconds: int | None = None) -> None:
        """Set a key->value with TTL (seconds). On error, log and no-op.

        TTL=None means keep default Redis behavior (no expiry) but callers should pass TTL for cached
        recommendations to avoid stale data lingering indefinitely.
        """
        try:
            self._ensure_client()
            if not self._available or self._client is None:
                return

            try:
                # Using ex to set TTL in seconds. value is expected to be a string (JSON payload).
                if ttl_seconds is not None:
                    self._client.set(key, value, ex=ttl_seconds)
                else:
                    self._client.set(key, value)
            except Exception:
                # Swallow exceptions: cache failures must not affect API behavior
                logger.exception("RedisCache SET failed for key=%s; write ignored", key)
        except Exception:
            logger.exception("Unexpected error in RedisCache.set for key=%s; write ignored", key)

    # ------------------------------------------------------------------
    # Invalidation and dirty-flag helpers (best-effort / non-blocking)
    # ------------------------------------------------------------------
    def invalidate_user_recommendations(self, user_id: str) -> None:
        """Best-effort invalidate all cached recommendation keys for a given user.

        Implementation notes:
        - Uses a simple key pattern that matches the cache-aside key format used by
          RecommendationService: "recommendations:user:{user_id}:..."
        - Performs a SCAN (via scan_iter) if available; falls back to KEYS for simplicity when
          scan_iter is not present. KEYS is potentially expensive on large keyspaces; this is
          acceptable for small/dev/test environments. In production consider a per-user single
          key or a Redis Set of keys to avoid KEYS/SCAN usage.
        - All exceptions are swallowed and logged: invalidation is best-effort and must not
          affect the main processing pipeline.
        """
        try:
            self._ensure_client()
            if not self._available or self._client is None:
                # Cache is disabled/unavailable; nothing to do
                return

            pattern = f"recommendations:user:{user_id}:*"

            try:
                # Prefer scan_iter for non-blocking iteration over large keyspaces
                if hasattr(self._client, "scan_iter"):
                    keys = list(self._client.scan_iter(match=pattern))
                else:
                    # Fall back to keys (blocking) as a best-effort fallback
                    keys = self._client.keys(pattern)

                if not keys:
                    logger.debug("invalidate_user_recommendations: no keys found for user %s", user_id)
                    return

                # Delete keys in a single call where supported
                try:
                    # redis-py delete accepts *keys; convert to list if necessary
                    self._client.delete(*keys)
                    logger.info("invalidate_user_recommendations: deleted %s keys for user %s", len(keys), user_id)
                except Exception:
                    # Some clients may not support varargs delete; fall back to iterative deletes
                    logger.exception("RedisCache.delete(*keys) failed; falling back to iterative delete")
                    for k in keys:
                        try:
                            self._client.delete(k)
                        except Exception:
                            logger.exception("Failed to delete cache key %s for user %s", k, user_id)
            except Exception:
                # Swallow any scanning/keys errors
                logger.exception("Failed to enumerate cache keys for invalidation for user %s; skipping", user_id)
        except Exception:
            # Defensive catch: _ensure_client or unexpected errors
            logger.exception("Unexpected error during invalidate_user_recommendations for user %s; skipping", user_id)

    def mark_user_dirty(self, user_id: str, ttl_seconds: int = 60) -> None:
        """Set a short-lived dirty marker for a user.

        This can be used instead of deleting all cached keys when you prefer a lighter-weight
        marker that services check before using cached payloads. We implement it as a simple
        key set with EXPIRE. Best-effort: swallow exceptions and log.
        """
        try:
            self._ensure_client()
            if not self._available or self._client is None:
                return

            try:
                key = f"recommendations:dirty:{user_id}"
                # Use set with ex to set ttl atomically
                self._client.set(key, "1", ex=ttl_seconds)
                logger.debug("mark_user_dirty: set dirty marker %s (ttl=%ss)", key, ttl_seconds)
            except Exception:
                logger.exception("Failed to set dirty marker for user %s; continuing", user_id)
        except Exception:
            logger.exception("Unexpected error in mark_user_dirty for user %s; continuing", user_id)


# Provide a module-level default cache instance for simple wiring.
_default_cache = None


def get_default_cache() -> RedisCache:
    """Return a shared RedisCache instance (singleton-like). Tests may patch this by monkeypatching.

    Keeping a default instance reduces boilerplate when wiring the RecommendationService in the API.
    """
    global _default_cache
    if _default_cache is None:
        _default_cache = RedisCache()
    return _default_cache


# ------------------------------------------------------------------
# Module-level convenience helpers for best-effort invalidation
# ------------------------------------------------------------------
def invalidate_user_recommendations(user_id: str) -> None:
    """Module-level convenience wrapper that invalidates all per-user recommendation cache keys.

    This wrapper is the simple API used by the worker to perform best-effort invalidation after
    updating per-user aggregates/scores. It never raises; errors are logged and swallowed so that
    calling processes are not impacted by cache availability.

    Key naming must match RecommendationService._make_cache_key pattern (recommendations:user:{user_id}:...)
    so the scan-based deletion will find keys produced by the cache-aside layer.
    """
    try:
        cache = get_default_cache()
        # Delegate the real work to the cache instance method which knows about the client
        cache.invalidate_user_recommendations(str(user_id))
    except Exception as exc:
        # Fail-open: log and continue. The worker must not be affected by cache issues.
        logger.warning("Failed to invalidate user recommendations for user %s: %s", user_id, exc)


def mark_user_dirty(user_id: str, ttl_seconds: int = 60) -> None:
    """Module-level wrapper to set a dirty marker for a user in Redis (best-effort).

    Provided as an optional approach to invalidation: services can check for the dirty marker
    and bypass cached values until the dirty TTL expires. Like the other helpers, this never raises.
    """
    try:
        cache = get_default_cache()
        cache.mark_user_dirty(str(user_id), ttl_seconds=ttl_seconds)
    except Exception as exc:
        logger.debug("Failed to mark user %s dirty (ttl=%s): %s", user_id, ttl_seconds, exc)
