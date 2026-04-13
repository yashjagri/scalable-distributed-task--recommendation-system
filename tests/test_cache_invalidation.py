"""
Unit tests for cache invalidation behavior.

These tests validate two things:
- The worker invokes the cache invalidation helper after persisting aggregated deltas.
- The invalidate_user_recommendations helper removes cached keys and the recommendation
  service/API repopulates the cache on subsequent reads.

We use a small in-memory FakeCache to avoid depending on a real Redis instance. We also
leverage the existing DB fixtures to persist recommendations so the API can return
fresh values.
"""
import os
import pytest
import json
from uuid import uuid4

from fastapi.testclient import TestClient
from unittest import mock

from app.db import SessionLocal, apply_schema_sql, engine
from app.repositories import UserRepository, ItemRepository, RecommendationRepository
from app.models_domain import User, Item, Recommendation

# Import modules under test
from app import recommendations_api
from app import cache as app_cache
from app.processor import worker as worker_module


@pytest.fixture(scope="module")
def prepare_db():
    """Apply schema once per test module using the provided schema/sql file."""
    base_dir = os.path.dirname(os.path.dirname(__file__))
    schema_path = os.path.join(base_dir, "schema", "schema.sql")
    apply_schema_sql(schema_path)
    yield
    # Teardown: drop tables to keep DB clean for subsequent runs.
    with engine.connect() as conn:
        conn.execute("DROP TABLE IF EXISTS recommendations;")
        conn.execute("DROP TABLE IF EXISTS events;")
        conn.execute("DROP TABLE IF EXISTS items;")
        conn.execute("DROP TABLE IF EXISTS users;")
        conn.commit()


class DummyConsumer:
    """Simple consumer stub with a commit() method used by worker._flush_batch in tests."""

    def __init__(self):
        self.committed = False

    def commit(self):
        self.committed = True


class FakeCache:
    """A very small in-memory cache implementation used for tests.

    It implements get/set and invalidate_user_recommendations so tests can verify
    that keys were added/removed. The key format follows RecommendationService._make_cache_key
    which includes 'recommendations:user:{user_id}:...'.
    """

    def __init__(self):
        # store maps key->value
        self.store = {}
        self.set_calls = []

    def get(self, key: str):
        return self.store.get(key)

    def set(self, key: str, value: str, ttl_seconds: int | None = None):
        self.store[key] = value
        self.set_calls.append((key, value, ttl_seconds))

    def invalidate_user_recommendations(self, user_id: str):
        prefix = f"recommendations:user:{user_id}:"
        keys_to_delete = [k for k in list(self.store.keys()) if k.startswith(prefix)]
        for k in keys_to_delete:
            del self.store[k]


def test_worker_calls_invalidate(prepare_db):
    """Ensure the worker calls the invalidate helper for affected users after DB write."""
    # Prepare DB: create a user, item and an initial recommendation so DB operations work
    session = SessionLocal()
    try:
        user_repo = UserRepository(session)
        item_repo = ItemRepository(session)
        rec_repo = RecommendationRepository(session)

        user = user_repo.create(User(id=None, email=f"worker-test+{uuid4()}@example.com"))
        item = item_repo.create(Item(id=None, metadata={"title": "Worker Item"}))

        # Seed an initial recommendation row for the user
        rec = Recommendation(user_id=user.id, item_id=item.id, score=1.0)
        rec_repo.upsert_many_for_user(user.id, [rec])
    finally:
        session.close()

    # Patch the module-level invalidate_user_recommendations to a mock so we can assert it was called
    with mock.patch("app.cache.invalidate_user_recommendations") as invalidate_mock:
        # Prepare a tiny batch representing an increment for this user/item
        batch = { (str(user.id), str(item.id)): 3.0 }
        consumer = DummyConsumer()

        # Call the worker flush function directly. It should write to DB and then call invalidate
        worker_module._flush_batch(consumer, batch)

        # Ensure our invalidate helper was called for the affected user
        invalidate_mock.assert_called()
        called_args = invalidate_mock.call_args[0]
        # First positional arg should be the user id (as string or UUID-like string)
        assert str(user.id) in called_args[0]


def test_invalidate_removes_cache_and_api_repopulates(prepare_db):
    """Test that the invalidate helper removes cached key(s) and the API repopulates cache on the next read.

    We swap the app's default cache and the recommendations_api service cache out for a FakeCache
    so we can observe set/get/delete behavior without a real Redis instance.
    """
    # Prepare DB state: user + item + recommendation
    session = SessionLocal()
    try:
        user_repo = UserRepository(session)
        item_repo = ItemRepository(session)
        rec_repo = RecommendationRepository(session)

        user = user_repo.create(User(id=None, email=f"invalidate-test+{uuid4()}@example.com"))
        item = item_repo.create(Item(id=None, metadata={"title": "Invalidate Item"}))

        rec = Recommendation(user_id=user.id, item_id=item.id, score=5.5)
        rec_repo.upsert_many_for_user(user.id, [rec])
    finally:
        session.close()

    # Prepare fake cache and wire it into both the module-level default and the service instance
    fake_cache = FakeCache()
    # Replace the module-level default cache so helper functions use our fake
    app_cache._default_cache = fake_cache
    # Also ensure the running recommendation service uses the fake cache
    recommendations_api.rec_service.cache = fake_cache

    # Prime the cache by calling the service (this should call fake_cache.set)
    rows = recommendations_api.rec_service.get_recommendations_for_user(user.id, n=10, offset=0)

    # Ensure the cache was populated
    assert fake_cache.set_calls, "Cache.set should have been called on cache miss"
    cache_key, cache_value, ttl = fake_cache.set_calls[-1]
    assert f"recommendations:user:{user.id}" in cache_key

    # Now call the module-level invalidation helper which should remove keys for this user
    app_cache.invalidate_user_recommendations(str(user.id))

    # After invalidation, the previously stored key must no longer be present
    assert cache_key not in fake_cache.store

    # Now call the HTTP API which should fetch from DB (cache miss) and repopulate fake cache again
    client = TestClient(recommendations_api.router.app if hasattr(recommendations_api, "router") else recommendations_api)
    # However recommendations_api is a router; using the shared FastAPI app requires import from ingest_api app
    # Instead use TestClient against the ingest app which includes the recommendations router
    from app.ingest_api import app as ingest_app
    client = TestClient(ingest_app)

    resp = client.get(f"/users/{user.id}/recommendations?n=5")
    assert resp.status_code == 200
    body = resp.json()
    assert "items" in body and len(body["items"]) >= 1

    # After the API call the cache should have been written again
    assert fake_cache.set_calls and len(fake_cache.set_calls) >= 2

