import asyncio

import redis.asyncio as aioredis
from fastapi import APIRouter
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from sqlalchemy import text

from app.config import settings
from app.db import engine
from app.workers.celery_app import celery_app

router = APIRouter()


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "booted"}


async def _check_postgres() -> str:
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
    return "ok"


async def _check_redis() -> str:
    client = aioredis.from_url(settings.REDIS_URL, socket_timeout=2)
    try:
        await client.ping()
    finally:
        await client.aclose()
    return "ok"


async def _check_worker() -> str:
    replies = await run_in_threadpool(celery_app.control.ping, timeout=1.0)
    if not replies:
        raise RuntimeError("no celery worker replied to ping")
    return f"ok ({len(replies)} worker(s))"


@router.get("/health/ready")
async def ready() -> JSONResponse:
    names = ("postgres", "redis", "celery_worker")
    results = await asyncio.gather(
        *(asyncio.wait_for(c(), timeout=3) for c in (_check_postgres, _check_redis, _check_worker)),
        return_exceptions=True,
    )
    checks = {n: (f"error: {type(r).__name__}" if isinstance(r, BaseException) else r) for n, r in zip(names, results)}
    ok = all(not isinstance(r, BaseException) for r in results)
    return JSONResponse(status_code=200 if ok else 503, content={"status": "ready" if ok else "not_ready", "checks": checks})
