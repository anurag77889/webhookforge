"""Integration tests for POST /events/{event_id}/replay."""

import asyncio
import uuid
from datetime import UTC, datetime
from unittest.mock import patch

import httpx

from app.config import settings
from app.database import SyncSessionFactory
from app.main import app
from app.models.delivery_attempt import DeliveryAttempt
from app.models.dlq_record import DLQRecord
from app.models.event import Event
from app.models.subscription import Subscription


def _async_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    )


def _seed_dlq_case(*, active: bool = True, replayed_at: datetime | None = None, attempts: int = 5):
    evt_id = uuid.uuid4()
    sub_id = uuid.uuid4()
    now = datetime.now(UTC)

    with SyncSessionFactory.begin() as session:
        session.add(
            Event(
                id=evt_id,
                idempotency_key=f"replay-{evt_id}",
                event_type="payment.failed",
                payload={"payment_id": "pay_1"},
            )
        )
        session.add(
            Subscription(
                id=sub_id,
                endpoint_url="https://replay.example.com/hook",
                event_types=["payment.failed"],
                secret="replay-secret",
                active=active,
            )
        )
        session.flush()
        final_attempt_id = None
        for num in range(1, attempts + 1):
            attempt_id = uuid.uuid4()
            final_attempt_id = attempt_id
            session.add(
                DeliveryAttempt(
                    id=attempt_id,
                    event_id=evt_id,
                    subscription_id=sub_id,
                    attempt_number=num,
                    status="dead_lettered" if num == attempts else "failed",
                    response_code=503,
                    attempted_at=now,
                    completed_at=now,
                )
            )
        session.flush()
        session.add(
            DLQRecord(
                event_id=evt_id,
                subscription_id=sub_id,
                final_attempt_id=final_attempt_id,
                reason="HTTP 503",
                replayed_at=replayed_at,
            )
        )
    return evt_id, sub_id


def _cleanup(evt_id: uuid.UUID, sub_id: uuid.UUID) -> None:
    with SyncSessionFactory.begin() as session:
        session.query(DLQRecord).filter_by(event_id=evt_id, subscription_id=sub_id).delete()
        session.query(DeliveryAttempt).filter_by(event_id=evt_id, subscription_id=sub_id).delete()
        session.query(Event).filter_by(id=evt_id).delete()
        session.query(Subscription).filter_by(id=sub_id).delete()


async def test_replay_requires_api_key() -> None:
    async with _async_client() as client:
        response = await client.post(
            f"/events/{uuid.uuid4()}/replay",
            json={"subscription_id": str(uuid.uuid4())},
        )
    assert response.status_code == 401


async def test_replay_returns_404_when_dlq_record_missing() -> None:
    async with _async_client() as client:
        response = await client.post(
            f"/events/{uuid.uuid4()}/replay",
            json={"subscription_id": str(uuid.uuid4())},
            headers={"X-API-Key": settings.API_KEY},
        )
    assert response.status_code == 404


async def test_replay_marks_replayed_and_enqueues_with_attempt_offset() -> None:
    evt_id, sub_id = _seed_dlq_case(active=True, attempts=5)
    try:
        with patch("app.api.events.deliver_webhook.delay") as mock_delay:
            async with _async_client() as client:
                response = await client.post(
                    f"/events/{evt_id}/replay",
                    json={"subscription_id": str(sub_id)},
                    headers={"X-API-Key": settings.API_KEY},
                )

        assert response.status_code == 202
        body = response.json()
        assert body["event_id"] == str(evt_id)
        assert body["subscription_id"] == str(sub_id)
        assert body["status"] == "queued"
        assert body["attempt_offset"] == 5
        assert body["replayed_at"] is not None
        mock_delay.assert_called_once_with(str(evt_id), str(sub_id), 5)

        with SyncSessionFactory() as session:
            dlq = session.query(DLQRecord).filter_by(event_id=evt_id, subscription_id=sub_id).one()
            assert dlq.replayed_at is not None
    finally:
        _cleanup(evt_id, sub_id)


async def test_replay_returns_409_when_already_replayed() -> None:
    evt_id, sub_id = _seed_dlq_case(active=True, replayed_at=datetime.now(UTC))
    try:
        with patch("app.api.events.deliver_webhook.delay") as mock_delay:
            async with _async_client() as client:
                response = await client.post(
                    f"/events/{evt_id}/replay",
                    json={"subscription_id": str(sub_id)},
                    headers={"X-API-Key": settings.API_KEY},
                )
        assert response.status_code == 409
        assert "already been replayed" in response.json()["detail"]
        mock_delay.assert_not_called()
    finally:
        _cleanup(evt_id, sub_id)


async def test_replay_returns_409_when_subscription_inactive() -> None:
    evt_id, sub_id = _seed_dlq_case(active=False)
    try:
        with patch("app.api.events.deliver_webhook.delay") as mock_delay:
            async with _async_client() as client:
                response = await client.post(
                    f"/events/{evt_id}/replay",
                    json={"subscription_id": str(sub_id)},
                    headers={"X-API-Key": settings.API_KEY},
                )
        assert response.status_code == 409
        assert "inactive" in response.json()["detail"]
        mock_delay.assert_not_called()

        with SyncSessionFactory() as session:
            dlq = session.query(DLQRecord).filter_by(event_id=evt_id, subscription_id=sub_id).one()
            assert dlq.replayed_at is None
    finally:
        _cleanup(evt_id, sub_id)


async def test_replay_reverts_replayed_at_and_returns_503_on_broker_failure() -> None:
    evt_id, sub_id = _seed_dlq_case(active=True)
    try:
        with patch(
            "app.api.events.deliver_webhook.delay",
            side_effect=ConnectionError("redis down"),
        ):
            async with _async_client() as client:
                response = await client.post(
                    f"/events/{evt_id}/replay",
                    json={"subscription_id": str(sub_id)},
                    headers={"X-API-Key": settings.API_KEY},
                )
        assert response.status_code == 503

        with SyncSessionFactory() as session:
            dlq = session.query(DLQRecord).filter_by(event_id=evt_id, subscription_id=sub_id).one()
            assert dlq.replayed_at is None
    finally:
        _cleanup(evt_id, sub_id)


async def test_replay_keeps_replayed_at_and_returns_503_on_timeout() -> None:
    evt_id, sub_id = _seed_dlq_case(active=True)
    try:
        with patch(
            "app.api.events.deliver_webhook.delay",
            side_effect=TimeoutError("enqueue timed out"),
        ):
            async with _async_client() as client:
                response = await client.post(
                    f"/events/{evt_id}/replay",
                    json={"subscription_id": str(sub_id)},
                    headers={"X-API-Key": settings.API_KEY},
                )
        assert response.status_code == 503
        assert "outcome unknown" in response.json()["detail"]

        with SyncSessionFactory() as session:
            dlq = session.query(DLQRecord).filter_by(event_id=evt_id, subscription_id=sub_id).one()
            assert dlq.replayed_at is not None
    finally:
        _cleanup(evt_id, sub_id)


async def test_replay_concurrent_requests_allow_only_one() -> None:
    evt_id, sub_id = _seed_dlq_case(active=True, attempts=5)
    try:
        with patch("app.api.events.deliver_webhook.delay") as mock_delay:
            async with _async_client() as client:
                responses = await asyncio.gather(
                    client.post(
                        f"/events/{evt_id}/replay",
                        json={"subscription_id": str(sub_id)},
                        headers={"X-API-Key": settings.API_KEY},
                    ),
                    client.post(
                        f"/events/{evt_id}/replay",
                        json={"subscription_id": str(sub_id)},
                        headers={"X-API-Key": settings.API_KEY},
                    ),
                )

        statuses = sorted(r.status_code for r in responses)
        assert statuses == [202, 409]
        mock_delay.assert_called_once_with(str(evt_id), str(sub_id), 5)
    finally:
        _cleanup(evt_id, sub_id)
