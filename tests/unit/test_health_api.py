"""Unit tests for the /health and /health/live endpoints."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from app.api import health as health_module
from app.main import app

client = TestClient(app)


@pytest.fixture(autouse=True)
def reset_worker_cache() -> None:
    health_module._cached_worker_count = 0
    health_module._cached_worker_checked_at = 0.0


def _mock_session(execute_side_effect=None):
    session = AsyncMock()
    if execute_side_effect is not None:
        session.execute.side_effect = execute_side_effect
    ctx = AsyncMock()
    ctx.__aenter__.return_value = session
    ctx.__aexit__.return_value = False
    return ctx


def _mock_inspector(active_return):
    inspector = MagicMock()
    inspector.active.return_value = active_return
    return inspector


def _mock_broker(ping_side_effect=None):
    broker = AsyncMock()
    if ping_side_effect is not None:
        broker.ping.side_effect = ping_side_effect
    return broker


def test_liveness_returns_200_without_checking_dependencies() -> None:
    response = client.get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "alive"}


def test_health_returns_200_when_all_dependencies_healthy() -> None:
    with (
        patch("app.api.health.SessionFactory", return_value=_mock_session()),
        patch("app.api.health.redis_client.ping", new_callable=AsyncMock),
        patch("app.api.health.settings.CELERY_BROKER_URL", "redis://broker:6379/1"),
        patch("app.api.health.Redis.from_url", return_value=_mock_broker()),
        patch("app.api.health.celery_app.control.inspect", return_value=_mock_inspector({"w1": []})),
    ):
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "healthy",
        "postgres": "connected",
        "redis": "connected",
        "broker": "connected",
        "celery_workers": 1,
    }


def test_health_returns_200_degraded_when_no_celery_workers() -> None:
    with (
        patch("app.api.health.SessionFactory", return_value=_mock_session()),
        patch("app.api.health.redis_client.ping", new_callable=AsyncMock),
        patch("app.api.health.celery_app.control.inspect", return_value=_mock_inspector({})),
    ):
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "degraded"
    assert response.json()["celery_workers"] == 0


def test_health_returns_503_when_postgres_fails() -> None:
    with (
        patch("app.api.health.SessionFactory", return_value=_mock_session(RuntimeError("db down"))),
        patch("app.api.health.redis_client.ping", new_callable=AsyncMock),
        patch("app.api.health.celery_app.control.inspect", return_value=_mock_inspector({"w1": []})),
    ):
        response = client.get("/health")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "degraded"
    assert body["postgres"] == "error: RuntimeError"
    assert body["redis"] == "connected"


def test_health_returns_503_when_redis_fails() -> None:
    with (
        patch("app.api.health.SessionFactory", return_value=_mock_session()),
        patch("app.api.health.redis_client.ping", new_callable=AsyncMock, side_effect=ConnectionError("redis down")),
        patch("app.api.health.celery_app.control.inspect", return_value=_mock_inspector({"w1": []})),
    ):
        response = client.get("/health")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "degraded"
    assert body["postgres"] == "connected"
    assert body["redis"] == "error: ConnectionError"


def test_health_returns_503_when_broker_fails() -> None:
    broker = _mock_broker(ping_side_effect=ConnectionError("broker down"))
    with (
        patch("app.api.health.SessionFactory", return_value=_mock_session()),
        patch("app.api.health.redis_client.ping", new_callable=AsyncMock),
        patch("app.api.health.settings.CELERY_BROKER_URL", "redis://broker:6379/1"),
        patch("app.api.health.Redis.from_url", return_value=broker),
        patch("app.api.health.celery_app.control.inspect", return_value=_mock_inspector({})),
    ):
        response = client.get("/health")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "degraded"
    assert body["redis"] == "connected"
    assert body["broker"] == "error: ConnectionError"
    broker.aclose.assert_awaited_once()


def test_health_caches_celery_worker_inspect() -> None:
    inspector = _mock_inspector({"w1": []})
    with (
        patch("app.api.health.SessionFactory", return_value=_mock_session()),
        patch("app.api.health.redis_client.ping", new_callable=AsyncMock),
        patch("app.api.health.celery_app.control.inspect", return_value=inspector),
    ):
        r1 = client.get("/health")
        r2 = client.get("/health")

    assert r1.status_code == 200
    assert r2.status_code == 200
    assert r2.json()["celery_workers"] == 1
    assert inspector.active.call_count == 1


def test_health_caches_zero_when_celery_inspect_fails() -> None:
    inspector = MagicMock()
    inspector.active.side_effect = ConnectionError("broker down")
    with (
        patch("app.api.health.SessionFactory", return_value=_mock_session()),
        patch("app.api.health.redis_client.ping", new_callable=AsyncMock),
        patch("app.api.health.celery_app.control.inspect", return_value=inspector),
    ):
        r1 = client.get("/health")
        r2 = client.get("/health")

    assert r1.json()["celery_workers"] == 0
    assert r2.json()["celery_workers"] == 0
    assert inspector.active.call_count == 1
