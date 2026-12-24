"""Route-level tests for the event ingestion endpoint."""

import asyncio
import time
import uuid
from unittest.mock import AsyncMock, patch

from fastapi import Response
from fastapi.testclient import TestClient

from app.api.events import create_event
from app.config import settings
from app.database import get_db
from app.main import app
from app.schemas.event import EventCreate
from app.services.events import IngestedEvent

client = TestClient(app)


def test_post_event_without_idempotency_key_returns_400() -> None:
    response = client.post(
        "/events",
        json={"event_type": "payment.success", "payload": {"amount": 100}},
        headers={"X-API-Key": settings.API_KEY},
    )
    assert response.status_code == 400
    assert "Idempotency-Key" in response.json()["detail"]


def test_post_event_returns_202_when_broker_enqueue_fails() -> None:
    event_id = uuid.uuid4()
    fake_session = AsyncMock()

    async def override_get_db():
        yield fake_session

    app.dependency_overrides[get_db] = override_get_db
    try:
        with (
            patch(
                "app.api.events.ingest_event",
                new_callable=AsyncMock,
                return_value=IngestedEvent(event_id=event_id, created=True, subscriptions_notified=2),
            ),
            patch(
                "app.api.events.dispatch_event.delay",
                side_effect=ConnectionError("redis down"),
            ),
        ):
            response = client.post(
                "/events",
                json={"event_type": "payment.success", "payload": {"amount": 100}},
                headers={
                    "X-API-Key": settings.API_KEY,
                    "Idempotency-Key": f"idem-{event_id}",
                },
            )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 202
    assert response.json() == {
        "event_id": str(event_id),
        "status": "queued",
        "subscriptions_notified": 2,
    }
    fake_session.execute.assert_awaited_once()
    fake_session.commit.assert_awaited_once()


async def test_post_event_does_not_block_event_loop_on_slow_broker() -> None:
    event_id = uuid.uuid4()
    ticks = 0

    def slow_delay(_eid: str) -> None:
        time.sleep(0.35)

    async def heartbeat() -> None:
        nonlocal ticks
        for _ in range(5):
            await asyncio.sleep(0.05)
            ticks += 1

    with (
        patch(
            "app.api.events.ingest_event",
            new_callable=AsyncMock,
            return_value=IngestedEvent(event_id=event_id, created=True, subscriptions_notified=1),
        ),
        patch("app.api.events.dispatch_event.delay", side_effect=slow_delay),
    ):
        result, _ = await asyncio.gather(
            create_event(
                EventCreate(event_type="payment.success", payload={"amount": 100}),
                AsyncMock(),
                None,
                Response(),
                idempotency_key=f"idem-{event_id}",
            ),
            heartbeat(),
        )

    assert result.event_id == event_id
    assert result.status == "queued"
    assert ticks >= 4
