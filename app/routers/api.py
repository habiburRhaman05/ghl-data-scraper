"""HTTP routes: GHL intake + admin job API."""

from __future__ import annotations

import hmac

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from app.config import settings
from app.jobs import pool, store

router = APIRouter()

MAX_BATCH = 1000


def _check(expected: str, given: str | None) -> None:
    if not expected:
        return
    if not given or not hmac.compare_digest(given, expected):
        raise HTTPException(401, "invalid or missing API key")


def require_intake(x_api_key: str | None = Header(None),
                   key: str | None = Query(None, description="alternative to X-API-Key")):
    _check(settings.intake_api_key, x_api_key or key)


def require_admin(x_api_key: str | None = Header(None)):
    if not settings.admin_api_key:
        raise HTTPException(503, "ADMIN_API_KEY is not configured")
    _check(settings.admin_api_key, x_api_key)


# ---------------------------------------------------------------------------
# intake  (GHL workflow "Webhook" / "Custom Webhook" action points here)
# ---------------------------------------------------------------------------

@router.post("/api/enrich", status_code=202, tags=["intake"],
             dependencies=[Depends(require_intake)])
async def enrich(request: Request, dry_run: bool = False):
    """Queue one contact (JSON object), a JSON array, or `{"contacts": [...]}`.

    Returns immediately with job ids; results are POSTed to the GHL webhook
    when ready. Add `?dry_run=true` to scrape without sending to GHL."""
    try:
        body = await request.json()
    except Exception:
        form = await request.form()
        body = dict(form) if form else None
    if body is None:
        raise HTTPException(400, "body must be JSON (object or array)")

    if isinstance(body, dict) and isinstance(body.get("contacts"), list):
        items = body["contacts"]
    elif isinstance(body, list):
        items = body
    elif isinstance(body, dict):
        items = [body]
    else:
        raise HTTPException(400, "body must be a JSON object or array")
    items = [i for i in items if isinstance(i, dict)]
    if not items:
        raise HTTPException(400, "no contacts in body")
    if len(items) > MAX_BATCH:
        raise HTTPException(413, f"max {MAX_BATCH} contacts per request")

    jobs = []
    for item in items:
        job = store.create(item, dry_run=dry_run)
        pool.enqueue(job["id"])
        jobs.append({"job_id": job["id"], "contact_id": job["contact_id"],
                     "website": job["website"] or None,
                     "warning": None if job["website"] else "no website found on contact"})
    return {"accepted": len(jobs), "queue_depth": pool.depth(), "jobs": jobs}


# ---------------------------------------------------------------------------
# admin
# ---------------------------------------------------------------------------

@router.get("/health", tags=["meta"])
def health():
    return {"ok": True, "queue_depth": pool.depth(), "busy_workers": pool.busy,
            "workers": settings.workers}


@router.get("/api/stats", tags=["admin"], dependencies=[Depends(require_admin)])
def stats():
    return {
        "counts": store.counts(),
        "total": len(store.index),
        "queue_depth": pool.depth(),
        "busy_workers": pool.busy,
        "workers": settings.workers,
        "finished_last_hour": store.recent_throughput(60),
        "webhook_url": settings.ghl_webhook_url,
        "retention_days": settings.job_retention_days,
    }


@router.get("/api/jobs", tags=["admin"], dependencies=[Depends(require_admin)])
def list_jobs(status: str | None = None, q: str | None = None,
              limit: int = Query(50, ge=1, le=500), offset: int = Query(0, ge=0)):
    items, total = store.list(status=status, q=q, limit=limit, offset=offset)
    return {"items": items, "total": total, "limit": limit, "offset": offset}


@router.get("/api/jobs/{job_id}", tags=["admin"], dependencies=[Depends(require_admin)])
def get_job(job_id: str):
    job = store.get(job_id)
    if not job:
        raise HTTPException(404, "job not found")
    return job


@router.post("/api/jobs/{job_id}/retry", tags=["admin"], dependencies=[Depends(require_admin)])
def retry_job(job_id: str, rescrape: bool = False):
    """Re-send the webhook (default) or scrape the website again (`?rescrape=true`)."""
    job = pool.retry(job_id, rescrape=rescrape)
    if not job:
        raise HTTPException(404, "job not found")
    return {"job_id": job_id, "status": job["status"]}


@router.post("/api/jobs/retry-failed", tags=["admin"], dependencies=[Depends(require_admin)])
def retry_failed():
    items, _ = store.list(status="delivery_failed,failed", limit=100_000)
    for i in items:
        pool.retry(i["id"])
    return {"requeued": len(items)}


@router.post("/api/test", tags=["admin"], dependencies=[Depends(require_admin)])
async def test(request: Request, dry_run: bool = True):
    """Dashboard test form: queue one contact, by default without sending to GHL."""
    body = await request.json()
    if not isinstance(body, dict):
        return JSONResponse({"detail": "JSON object expected"}, status_code=400)
    job = store.create(body, dry_run=dry_run)
    pool.enqueue(job["id"])
    return {"job_id": job["id"], "status": job["status"]}
