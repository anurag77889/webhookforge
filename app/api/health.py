"""Active dependency health checks."""

import asyncio
import time
from typing import Any

from fastapi import APIRouter, Response
from fastapi import status as http_status
from redis.asyncio import Redis
from sqlalchemy import text

from app.celery_app import celery_app
from app.config import settings
from app.database import SessionFactory
from app.redis_client import redis_client

router = APIRouter(prefix="/health", tags=["health"])
_cached_worker_count: int = 0
_cached_worker_checked_at: float = 0.0
_WORKER_CACHE_TTL_SECONDS = 5.0


@router.get("/live")
async def liveness() -> dict[str, str]:
    return {"status": "alive"}


@router.get("")
async def health(response: Response) -> dict[str, Any]:
    checks: dict[str, str | int] = {}

    try:
        async with SessionFactory() as session:
            await session.execute(text("SELECT 1"))
        checks["postgres"] = "connected"
    except Exception as exc:  # pragma: no cover - depends on deployed infrastructure
        checks["postgres"] = f"error: {exc.__class__.__name__}"

    try:
        await redis_client.ping()
        checks["redis"] = "connected"
    except Exception as exc:  # pragma: no cover - depends on deployed infrastructure
        checks["redis"] = f"error: {exc.__class__.__name__}"

    checks["broker"] = await _check_broker(checks["redis"])
    checks["celery_workers"] = await _get_celery_worker_count()

    dependencies_healthy = all(
        checks[name] == "connected" for name in ("postgres", "redis", "broker")
    )
    if not dependencies_healthy:
        response.status_code = http_status.HTTP_503_SERVICE_UNAVAILABLE
    status = "healthy" if dependencies_healthy and checks["celery_workers"] else "degraded"
    return {"status": status, **checks}


async def _check_broker(redis_status: str | int) -> str:
    if settings.broker_url == settings.REDIS_URL:
        return str(redis_status)

    broker = Redis.from_url(
        settings.broker_url,
        socket_connect_timeout=1.0,
        socket_timeout=1.0,
    )
    try:
        await broker.ping()
        return "connected"
    except Exception as exc:  # pragma: no cover - broker-dependent
        return f"error: {exc.__class__.__name__}"
    finally:
        await broker.aclose()


async def _get_celery_worker_count() -> int:
    global _cached_worker_checked_at, _cached_worker_count
    now = time.monotonic()

    if _cached_worker_checked_at > 0 and (now - _cached_worker_checked_at) < _WORKER_CACHE_TTL_SECONDS:
        return _cached_worker_count

    try:
        inspector = celery_app.control.inspect(timeout=1.0)
        active = await asyncio.to_thread(inspector.active)
        _cached_worker_count = len(active or {})
    except Exception:  # pragma: no cover - broker-dependent
        _cached_worker_count = 0

    _cached_worker_checked_at = now
    return _cached_worker_count
