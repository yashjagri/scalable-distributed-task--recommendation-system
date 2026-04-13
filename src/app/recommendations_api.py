"""
FastAPI router that serves per-user recommendations by reading precomputed
scores from Postgres and returning the top-N items (with offset pagination).

Design notes / behavior:
- GET /users/{user_id}/recommendations?n=10&offset=0
- Validates query params with FastAPI Query validators (n: 1..MAX_LIMIT, offset >= 0)
- Verifies the user exists -> 404 if missing
- Uses RecommendationService (cache-aside) to fetch and cache hot reads
- Returns stable JSON shape via Pydantic response models defined in src/app/schemas.py

We keep the same response shapes and handler signature so existing clients/tests are unaffected.
This module also accepts an optional X-Correlation-ID header and sets it into the logging context
so recommendation API logs can be correlated with ingest API / worker logs when clients pass a
correlation id.
"""
from __future__ import annotations

from typing import Generator, List, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Header, BackgroundTasks
from pydantic import BaseModel
from sqlalchemy.orm import Session

from .db import SessionLocal
from .repositories import UserRepository
from . import schemas

# Import the recommendation service and default cache. The service encapsulates
# Redis logic so the API handler remains simple and focused on HTTP semantics.
from .services.recommendation_service import RecommendationService
from .cache import get_default_cache

# Import correlation-id helpers so the API can honor an incoming header
from .logging_setup import set_correlation_id, clear_correlation_id
from . import config

# Import snapshot export module to allow triggering exports from the API
from . import snapshot_export

# Create an APIRouter so this module can be included into the main FastAPI app
router = APIRouter()

# Reasonable upper bound for 'n' to prevent very large responses / abuse
MAX_LIMIT = 100


class SnapshotRequest(BaseModel):
    """Schema for admin-triggered snapshot export request.

    Fields:
      - bucket: optional S3 bucket override (falls back to config.AWS_S3_BUCKET)
      - prefix: optional S3 key prefix
      - top_n: number of recommendations per user
      - format: 'jsonl' or 'csv'
      - batch_size: paging size when iterating users (DB-side)
    """

    bucket: Optional[str] = None
    prefix: Optional[str] = None
    top_n: int = 50
    format: str = "jsonl"
    batch_size: int = 1000


def get_db() -> Generator[Session, None, None]:
    """Dependency that provides a SQLAlchemy session and ensures it is closed.

    Using the same pattern across endpoints keeps lifecycle management explicit and
    avoids leaking opened sessions during tests or production.
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# Instantiate a module-level RecommendationService using the default cache.
# This simple wiring is convenient for the existing app layout and tests. Tests may
# patch `rec_service` to simulate cache hits/misses or Redis failures.
rec_service = RecommendationService(session_factory=SessionLocal, cache=get_default_cache())


@router.get(
    "/users/{user_id}/recommendations",
    response_model=schemas.RecommendationsResponse,
    summary="Get top-N recommendations for a user",
    description=(
        "Return precomputed recommendations for a user ordered by score descending. "
        "Supports pagination via `n` (limit) and `offset`."
    ),
)
def get_recommendations(
    user_id: str,
    request: Request,
    x_correlation_id: Optional[str] = Header(None, alias=config.CORRELATION_ID_HEADER),
    n: int = Query(10, ge=1, le=MAX_LIMIT, description="Number of recommendations to return"),
    offset: int = Query(0, ge=0, description="Result set offset for pagination"),
    db: Session = Depends(get_db),
) -> schemas.RecommendationsResponse:
    """API handler that returns top-N recommendation items for a given user.

    Implementation notes:
    - user_id is accepted as a path string and validated/parsed to UUID. If parsing fails
      we return HTTP 422 via FastAPI's HTTPException with 422 status code.
    - We optionally accept X-Correlation-ID header and set it in the logging context to allow tracing.
    - We explicitly check the user exists via UserRepository.get_by_id and return 404 if not.
    - The RecommendationService performs a cache-aside lookup and returns a list of dicts
      shaped as the repository's get_top_n_with_items. The API maps these into Pydantic models.
    """
    # If client provided correlation id, set it on context so logs include it for the duration
    if x_correlation_id:
        set_correlation_id(x_correlation_id)

    try:
        # Validate user_id is a UUID; if not, return HTTP 422 to indicate invalid input
        try:
            user_uuid = UUID(user_id)
        except Exception:
            # FastAPI would normally return 422 for invalid path/param types, but because we
            # accept user_id as a free-form str we must validate and return 422 explicitly here.
            raise HTTPException(status_code=422, detail=f"Invalid user_id: '{user_id}' is not a valid UUID")

        # Verify user exists
        user_repo = UserRepository(db)
        user = user_repo.get_by_id(user_uuid)
        if user is None:
            # Consistent 404 with helpful message per acceptance criteria
            raise HTTPException(status_code=404, detail=f"User {user_id} not found")

        # Use RecommendationService which handles cache-first lookup and DB fallback
        rows = rec_service.get_recommendations_for_user(user_uuid, n, offset=offset)

        # Map repository rows into Pydantic models (RecommendationItem) using the schemas module
        items: List[schemas.RecommendationItem] = []
        for row in rows:
            # Each row is expected to be a dict with keys: item_id (str), score (float), title (opt)
            items.append(
                schemas.RecommendationItem(item_id=row.get("item_id"), score=row.get("score"), title=row.get("title"))
            )

        return schemas.RecommendationsResponse(items=items)
    finally:
        # Clear correlation id if we set it here to avoid leaking it to other requests handled
        if x_correlation_id:
            clear_correlation_id()


# -------------------------- Admin snapshot trigger --------------------------
@router.post(
    "/admin/export-snapshot",
    summary="Trigger a background export snapshot of recommendations to S3",
)
def trigger_export_snapshot(
    request: SnapshotRequest,
    background_tasks: BackgroundTasks,
    x_correlation_id: Optional[str] = Header(None, alias=config.CORRELATION_ID_HEADER),
):
    """
    Admin-only endpoint to start a background snapshot/export job.

    Notes:
    - This endpoint returns immediately with a job_id and the expected S3 key where the
      snapshot will be uploaded. The actual export runs in the background using FastAPI's
      BackgroundTasks facility.
    - Security: this is an admin/ops operation. If your project has auth, gate this route.
    - The background task logs progress and errors. The API does not stream progress updates.
    """
    # Set correlation id for background task logs if provided
    if x_correlation_id:
        set_correlation_id(x_correlation_id)

    # Resolve bucket from payload or config
    bucket = request.bucket or getattr(config, "AWS_S3_BUCKET", None)
    if not bucket:
        raise HTTPException(status_code=400, detail="S3 bucket must be provided in request or configured via AWS_S3_BUCKET")

    # Compute an expected key so callers can know where to look. Use the same helper as snapshot_export.
    ext = "csv" if request.format == "csv" else "jsonl"
    key = snapshot_export._make_s3_key(request.prefix or getattr(config, "SNAPSHOT_S3_PREFIX", None), ext=ext)

    # Create a lightweight job id for tracking in logs. For a more advanced system you could persist job state.
    job_id = str(uuid.uuid4())

    # Kick off background task. We pass minimal params; snapshot_export will log progress and final location.
    background_tasks.add_task(
        _run_snapshot_background,
        job_id,
        bucket,
        key,
        request.top_n,
        request.format,
        request.batch_size,
    )

    # Return immediate response containing job metadata
    return {"job_id": job_id, "s3_key": key, "status": "started"}


def _run_snapshot_background(job_id: str, bucket: str, s3_key: str, top_n: int, fmt: str, batch_size: int) -> None:
    """Background wrapper that calls snapshot_export.export_snapshot_to_s3 and logs results.

    The wrapper maps the incoming 's3_key' (that was predicted) into the snapshot_export call by
    passing s3_prefix derived from the key's parent path. This keeps the API's expected key
    deterministic while letting the exporter generate filenames if needed.
    """
    # We intentionally avoid propagating exceptions: snapshot_export logs them. If you want
    # more robust job tracking, persist job state to DB or a job queue instead.
    try:
        # Derive prefix from full key if it contains '/'
        if "/" in s3_key:
            prefix = "/".join(s3_key.split("/")[:-1])
        else:
            prefix = None

        logger.info("Background snapshot job %s starting: s3://%s/%s top_n=%s", job_id, bucket, s3_key, top_n)
        summary = snapshot_export.export_snapshot_to_s3(
            s3_bucket=bucket,
            s3_prefix=prefix,
            top_n=top_n,
            fmt=fmt,
            batch_size=batch_size,
        )
        logger.info("Background snapshot job %s finished: %s", job_id, summary)
    except Exception as exc:
        logger.exception("Background snapshot job %s failed: %s", job_id, exc)
