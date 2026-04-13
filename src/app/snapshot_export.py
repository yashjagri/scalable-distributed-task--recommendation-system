import os
import json
import uuid
import time
import logging
import argparse
import tempfile
from datetime import datetime
from typing import Optional, Iterable, List, Dict, Any
from uuid import UUID

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import select

from .db import SessionLocal
from .models_db import UserORM
from .services.recommendation_service import RecommendationService
from .logging_setup import get_logger
from . import config

# Module-level logger for this job-like utility
logger = get_logger("app.snapshot_export")


def _iter_user_ids(session_factory, batch_size: int = 1000) -> Iterable[UUID]:
    """
    Memory-safe iterator over user ids using simple paging (offset-based).

    Notes:
    - For very large user tables offset-based paging can be inefficient; a keyset approach
      would be preferred in production (e.g. WHERE id > last_id ORDER BY id LIMIT ...).
    - We keep this implementation simple and robust for MVP/testing. Tests can monkeypatch
      this function to provide deterministic user ids without DB access.
    """
    offset = 0

    while True:
        session = session_factory()
        try:
            stmt = select(UserORM.id).order_by(UserORM.created_at).limit(batch_size).offset(offset)
            rows = session.execute(stmt).scalars().all()
            if not rows:
                break

            for uid in rows:
                yield uid

            offset += len(rows)
        finally:
            try:
                session.close()
            except Exception:
                # Best-effort close; log at debug to avoid noisy logs in happy path
                logger.debug("Failed to close DB session in _iter_user_ids")


def _make_s3_key(prefix: Optional[str], ext: str = "jsonl") -> str:
    """
    Build an S3 key that includes a timestamp and a random UUID for uniqueness.
    Example: "prefix/recommendations_snapshot_2026-03-19T12:34:56Z_3a1f.jsonl"
    """
    ts = datetime.utcnow().strftime("%Y-%m-%dT%H-%M-%SZ")
    unique = uuid.uuid4().hex[:8]
    filename = f"recommendations_snapshot_{ts}_{unique}.{ext}"
    if prefix:
        # Ensure no leading/trailing slashes cause accidental double-slashes
        prefix = prefix.strip("/")
        return f"{prefix}/{filename}"
    return filename


def export_snapshot_to_s3(
    s3_bucket: Optional[str] = None,
    s3_prefix: Optional[str] = None,
    top_n: int = 50,
    fmt: str = "jsonl",
    batch_size: int = 1000,
    session_factory=SessionLocal,
    aws_region: Optional[str] = None,
    max_s3_upload_attempts: int = 3,
) -> Dict[str, Any]:
    """
    Export top-N recommendations per user to a temporary file and upload to S3.

    Returns a dict with keys: s3_key, s3_bucket, num_users, num_records, duration_seconds

    Design notes and safety:
    - Streams results to a temporary file (no in-memory accumulation of all users)
    - Iterates users in batches via _iter_user_ids
    - Uses RecommendationService to avoid reimplementing recommendation logic
    - Uploads the completed file to S3 via boto3.client.upload_file with a small retry loop
    """
    start_ts = time.time()

    # Resolve bucket from parameters or configuration
    bucket = s3_bucket or getattr(config, "AWS_S3_BUCKET", None)
    if not bucket:
        raise ValueError("S3 bucket must be provided either as argument or via AWS_S3_BUCKET config")

    region = aws_region or getattr(config, "AWS_REGION", None)

    # Normalize format
    fmt = (fmt or "jsonl").lower()
    if fmt not in ("jsonl", "csv"):
        raise ValueError("Unsupported format: %s" % fmt)

    # Prepare S3 key
    s3_key = _make_s3_key(s3_prefix or getattr(config, "SNAPSHOT_S3_PREFIX", None), ext=("csv" if fmt == "csv" else "jsonl"))

    # Create recommendation service instance that reuses the same session factory
    rec_service = RecommendationService(session_factory=session_factory, cache=None)

    # Counters for observability
    num_users = 0
    num_records = 0

    # Use NamedTemporaryFile(delete=False) so we can close and upload by path across platforms
    tmp_file = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", delete=False, suffix=f".{fmt}")
    tmp_path = tmp_file.name

    logger.info("Starting snapshot export: bucket=%s key=%s top_n=%s batch_size=%s temp=%s", bucket, s3_key, top_n, batch_size, tmp_path)

    try:
        with tmp_file:
            # Write header for CSV if requested
            if fmt == "csv":
                # We'll write rows as: user_id,rank,item_id,score
                tmp_file.write("user_id,rank,item_id,score\n")

            # Iterate users using our batch iterator
            for user_id in _iter_user_ids(session_factory, batch_size=batch_size):
                # rec_service expects a UUID (or something convertible). Ensure type correctness.
                try:
                    recs = rec_service.get_recommendations_for_user(user_id, top_n, offset=0)
                except Exception as exc:
                    # Log and skip this user; we don't want the whole export to fail due to one bad user
                    logger.exception("Failed to fetch recommendations for user %s: %s", user_id, exc)
                    continue

                # Write JSON Lines (primary format). Each line is one user's recommendations.
                if fmt == "jsonl":
                    line_obj = {"user_id": str(user_id), "recommendations": recs}
                    try:
                        tmp_file.write(json.dumps(line_obj, ensure_ascii=False) + "\n")
                    except Exception:
                        # Defensive: if serialization fails for a particular row, log and skip
                        logger.exception("Failed to serialize recommendations for user %s; skipping", user_id)
                        continue
                    num_records += 1
                else:
                    # CSV: write one row per recommendation with rank
                    rank = 1
                    for r in recs:
                        item_id = r.get("item_id")
                        score = r.get("score")
                        # Write a simple CSV line; values are expected to be simple primitives
                        # We do minimal escaping by wrapping fields that may contain commas in quotes
                        def _esc(v):
                            s = "" if v is None else str(v)
                            if "," in s or "\n" in s or '"' in s:
                                s = '"' + s.replace('"', '""') + '"'
                            return s

                        tmp_file.write(f"{_esc(user_id)},{rank},{_esc(item_id)},{_esc(score)}\n")
                        rank += 1
                        num_records += 1

                num_users += 1

                # Periodic progress logging for long runs
                if num_users % max(1, batch_size // 5) == 0:
                    logger.info("Snapshot progress: exported %s users so far", num_users)

        # Finished writing local file; now upload to S3
        s3_client = boto3.client("s3", region_name=region) if region else boto3.client("s3")

        # Upload with a small retry loop
        attempt = 0
        while True:
            attempt += 1
            try:
                logger.info("Uploading snapshot to s3://%s/%s (attempt %s)", bucket, s3_key, attempt)
                # Use upload_file which accepts local path and streams multipart where necessary
                s3_client.upload_file(tmp_path, bucket, s3_key)
                logger.info("Upload succeeded: s3://%s/%s", bucket, s3_key)
                break
            except (BotoCoreError, ClientError, Exception) as exc:
                logger.exception("S3 upload attempt %s failed: %s", attempt, exc)
                if attempt >= max_s3_upload_attempts:
                    raise
                # Small exponential backoff
                time.sleep(1.0 * (2 ** (attempt - 1)))

        duration = time.time() - start_ts
        summary = {
            "s3_key": s3_key,
            "s3_bucket": bucket,
            "num_users": num_users,
            "num_records": num_records,
            "duration_seconds": duration,
        }

        logger.info("Snapshot export completed: %s", summary)
        return summary

    finally:
        # Always attempt to remove the temporary file; log but don't raise if remove fails
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
                logger.debug("Removed temporary snapshot file %s", tmp_path)
        except Exception:
            logger.exception("Failed to remove temporary file %s", tmp_path)


# --------------------- CLI Entrypoint ---------------------
def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export top-N recommendations per user to S3 (JSON Lines or CSV)")
    parser.add_argument("--bucket", help="S3 bucket to upload snapshot to (env AWS_S3_BUCKET as fallback)")
    parser.add_argument("--prefix", help="Optional S3 key prefix (folder) to place snapshots under")
    parser.add_argument("--top-n", type=int, default=50, help="Top-N recommendations per user")
    parser.add_argument("--format", choices=["jsonl", "csv"], default="jsonl", help="Output format")
    parser.add_argument("--batch-size", type=int, default=1000, help="How many users to page per DB query")
    parser.add_argument("--region", help="AWS region (optional)")
    return parser.parse_args()


def main():
    """CLI entrypoint to run the export from command line.

    Example:
      python -m src.app.snapshot_export --bucket my-bucket --prefix snapshots --top-n 50
    """
    args = _parse_args()

    # Configure logging according to app config (best-effort)
    # The app's logging setup has already been configured when imported in FastAPI; CLI usage
    # may choose to configure separately. Here we rely on the default logger configuration.

    bucket = args.bucket or getattr(config, "AWS_S3_BUCKET", None)
    if not bucket:
        raise SystemExit("S3 bucket must be provided via --bucket or AWS_S3_BUCKET environment variable")

    try:
        summary = export_snapshot_to_s3(
            s3_bucket=bucket,
            s3_prefix=args.prefix or getattr(config, "SNAPSHOT_S3_PREFIX", None),
            top_n=args.top_n,
            fmt=args.format,
            batch_size=args.batch_size,
            aws_region=args.region or getattr(config, "AWS_REGION", None),
        )
        print("Snapshot exported:", summary)
    except Exception as exc:
        logger.exception("Snapshot export failed: %s", exc)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
