"""Analytics API application.

Run locally:  uvicorn miop.api.main:app --port 8000   (docs at /docs)
"""

from __future__ import annotations

import time
import uuid

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from miop import __version__
from miop.api.db import DatabaseUnavailableError
from miop.api.routes.analytics import router
from miop.api.services.analytics import NotFoundError
from miop.common.logging import get_logger

log = get_logger("miop.api")

app = FastAPI(
    title="Moroccan Industrial Operations - Analytics API",
    version=__version__,
    description=(
        "Fleet, fuel, maintenance and data-quality analytics served from the PostgreSQL warehouse "
        "(dbt marts). Read-only, least-privilege database role."
    ),
    contact={"name": "Data Engineering"},
)
app.include_router(router)


@app.middleware("http")
async def access_log(request: Request, call_next):
    request_id = request.headers.get("x-request-id", uuid.uuid4().hex[:12])
    started = time.perf_counter()
    response = await call_next(request)
    response.headers["x-request-id"] = request_id
    log.info(
        "request",
        extra={
            "fields": {
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status": response.status_code,
                "duration_ms": round((time.perf_counter() - started) * 1000, 1),
            }
        },
    )
    return response


@app.exception_handler(NotFoundError)
async def not_found(_: Request, exc: NotFoundError) -> JSONResponse:
    return JSONResponse(status_code=404, content={"error": "not_found", "detail": str(exc)})


@app.exception_handler(DatabaseUnavailableError)
async def db_unavailable(_: Request, exc: DatabaseUnavailableError) -> JSONResponse:
    log.error("database unavailable", extra={"fields": {"error": str(exc)}})
    return JSONResponse(
        status_code=503,
        content={"error": "database_unavailable", "detail": "the analytical warehouse is not reachable"},
    )


@app.exception_handler(Exception)
async def unhandled(_: Request, exc: Exception) -> JSONResponse:
    log.exception("unhandled error")
    return JSONResponse(status_code=500, content={"error": "internal_error", "detail": type(exc).__name__})
