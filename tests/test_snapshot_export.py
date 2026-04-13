import os
import json
import tempfile
from uuid import uuid4
from unittest import mock

import pytest

from app import snapshot_export


class DummyService:
    """A tiny fake RecommendationService used to return deterministic recommendations.

    We patch snapshot_export.RecommendationService to this class for tests so no DB
    dependency is required.
    """

    def __init__(self, session_factory=None, cache=None, ttl_seconds=None):
        pass

    def get_recommendations_for_user(self, user_id, n, offset=0):
        # Return two mock recommendation dicts per user
        return [
            {"item_id": f"item-{user_id}-1", "score": 0.9},
            {"item_id": f"item-{user_id}-2", "score": 0.7},
        ]


def test_export_snapshot_to_s3_writes_file_and_uploads(monkeypatch, tmp_path):
    # Prepare a fake small user list via monkeypatching the iterator
    fake_users = [str(uuid4()), str(uuid4()), str(uuid4())]

    def fake_iter_users(session_factory, batch_size=1000):
        for u in fake_users:
            yield u

    monkeypatch.setattr(snapshot_export, "_iter_user_ids", fake_iter_users)

    # Patch RecommendationService with DummyService so export doesn't touch DB
    monkeypatch.setattr(snapshot_export, "RecommendationService", DummyService)

    # Patch boto3 client so no real AWS calls are made. Capture upload_file args.
    fake_upload_calls = []

    class FakeS3Client:
        def upload_file(self, path, bucket, key):
            # Record that upload was called and confirm file exists
            fake_upload_calls.append((path, bucket, key))
            assert os.path.exists(path)

    monkeypatch.setattr("boto3.client", lambda *args, **kwargs: FakeS3Client())

    # Choose a dummy bucket
    bucket = "test-bucket"

    # Run the export - it should not raise
    summary = snapshot_export.export_snapshot_to_s3(
        s3_bucket=bucket,
        s3_prefix="tests/snapshots",
        top_n=2,
        fmt="jsonl",
        batch_size=2,
    )

    # Assert summary contains expected keys and counters
    assert summary["s3_bucket"] == bucket
    assert summary["num_users"] == len(fake_users)
    assert summary["num_records"] == len(fake_users)  # JSONL: one record per user
    assert fake_upload_calls, "upload_file should have been called"

    # Inspect the uploaded file path and ensure its contents are newline-delimited JSON
    uploaded_path, uploaded_bucket, uploaded_key = fake_upload_calls[0]
    assert uploaded_bucket == bucket
    with open(uploaded_path, "r", encoding="utf-8") as fh:
        lines = [l.strip() for l in fh.readlines() if l.strip()]
        assert len(lines) == len(fake_users)
        # Validate JSON structure for first line
        obj = json.loads(lines[0])
        assert "user_id" in obj and "recommendations" in obj


def test_export_snapshot_to_s3_csv(monkeypatch):
    # Test CSV output path: ensure CSV header present and rows written
    fake_users = [str(uuid4()), str(uuid4())]

    def fake_iter_users(session_factory, batch_size=1000):
        for u in fake_users:
            yield u

    monkeypatch.setattr(snapshot_export, "_iter_user_ids", fake_iter_users)
    monkeypatch.setattr(snapshot_export, "RecommendationService", DummyService)

    fake_upload_calls = []

    class FakeS3Client:
        def upload_file(self, path, bucket, key):
            fake_upload_calls.append((path, bucket, key))
            assert os.path.exists(path)

    monkeypatch.setattr("boto3.client", lambda *args, **kwargs: FakeS3Client())

    summary = snapshot_export.export_snapshot_to_s3(s3_bucket="b", s3_prefix=None, top_n=2, fmt="csv", batch_size=10)

    assert summary["num_users"] == len(fake_users)
    assert summary["num_records"] >= len(fake_users)
    assert fake_upload_calls

    path, _, _ = fake_upload_calls[0]
    with open(path, "r", encoding="utf-8") as fh:
        header = fh.readline().strip()
        assert header == "user_id,rank,item_id,score"
