import pytest
import asyncio

from fastapi.testclient import TestClient

# Import the running app (ingest_api.app includes recommendations router which now includes health router)
from app.ingest_api import app

# Import the health module so we can patch probe helpers
from app import health as health_mod


client = TestClient(app)


@pytest.mark.asyncio
async def test_health_liveness_endpoint():
    """Liveness (/health) should return 200 and contain status and uptime_seconds"""
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert "status" in body
    assert body["status"] == "ok"
    assert "uptime_seconds" in body


@pytest.mark.asyncio
async def test_readiness_success(monkeypatch):
    """Simulate all dependency probes succeeding -> /ready should return 200 and overall status ok"""

    async def _ok_postgres(timeout):
        return {"status": "ok", "details": "SELECT 1 succeeded (mock)"}

    async def _ok_redis(timeout):
        return {"status": "ok", "details": "redis mock connected"}

    async def _ok_kafka(timeout):
        return {"status": "ok", "details": "tcp connect mock"}

    # Patch probe functions on the health module
    monkeypatch.setattr(health_mod, "check_postgres", _ok_postgres)
    monkeypatch.setattr(health_mod, "check_redis", _ok_redis)
    monkeypatch.setattr(health_mod, "check_kafka", _ok_kafka)

    resp = client.get("/ready")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body.get("status") == "ok"
    checks = body.get("checks", {})
    assert checks.get("postgres", {}).get("status") == "ok"
    assert checks.get("redis", {}).get("status") == "ok"
    assert checks.get("kafka", {}).get("status") == "ok"


@pytest.mark.asyncio
async def test_readiness_one_failure(monkeypatch):
    """Simulate one probe failing -> /ready should return 503 and failing dep present in JSON"""

    async def _ok_postgres(timeout):
        return {"status": "ok", "details": "SELECT 1 succeeded (mock)"}

    async def _bad_redis(timeout):
        # Simulate a timeout-like failure raised by the probe function
        raise Exception("connection refused (mock)")

    async def _ok_kafka(timeout):
        return {"status": "ok", "details": "tcp connect mock"}

    monkeypatch.setattr(health_mod, "check_postgres", _ok_postgres)
    monkeypatch.setattr(health_mod, "check_redis", _bad_redis)
    monkeypatch.setattr(health_mod, "check_kafka", _ok_kafka)

    resp = client.get("/ready")
    # When a failure is present our endpoint raises HTTPException with detail=report -> status 503
    assert resp.status_code == 503, resp.text
    body = resp.json()

    # The FastAPI HTTPException detail is returned as the response body here; ensure keys exist
    assert body.get("detail") is not None
    detail = body.get("detail")
    assert detail.get("status") == "unready"
    checks = detail.get("checks", {})
    # redis should be marked as fail (our patched function raised; readiness_report catches it)
    assert checks.get("redis", {}).get("status") == "fail"
    assert "connection refused" in checks.get("redis", {}).get("error", "").lower()
