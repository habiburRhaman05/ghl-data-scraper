"""FastAPI application entrypoint."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import settings
from app.jobs import pool
from app.routers import api, dashboard

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

DESCRIPTION = """
Enriches GoHighLevel contacts from their company website.

1. GHL posts a contact to **`POST /api/enrich`** (header `X-API-Key` or `?key=`).
2. The contact is saved to disk and queued -> `202` immediately.
3. A worker crawls the website (homepage + contact/about/team pages) for
   emails, phones, address, founder/owner, social profiles and more.
4. The result is POSTed to the GHL inbound webhook with
   `new_data` (missing in CRM) and `changes` (CRM differs from website).

Dashboard: **`/admin/dashboard`**.
"""


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not settings.intake_api_key:
        logging.warning("INTAKE_API_KEY is unset - /api/enrich accepts anyone")
    if not settings.admin_api_key:
        logging.warning("ADMIN_API_KEY is unset - dashboard/admin routes return 503")
    pool.start()
    try:
        yield
    finally:
        pool.stop()


app = FastAPI(title=settings.api_title, description=DESCRIPTION, version="2.0.0",
              lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

app.include_router(api.router)
app.include_router(dashboard.router)


@app.get("/", include_in_schema=False)
def root():
    return {"name": settings.api_title, "docs": "/docs", "dashboard": "/admin/dashboard",
            "intake": "POST /api/enrich", "health": "/health"}
