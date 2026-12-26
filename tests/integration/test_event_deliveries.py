"""Integration tests for GET /events/{event_id}/deliveries."""

import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy.exc import IntegrityError

from app.config import settings
from app.database import SyncSessionFactory
from app.main import app
from app.models.delivery_attempt import DeliveryAttempt
from app.models.event import Event
from app.models.subscription import Subscription


def _async_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    )


async def test_get_deliveries_requires_api_key() -> None:
    event_id = uuid.uuid4()
    async with _async_client() as client:
        response = await client.get(f"/events/{event_id}/deliveries")
    assert response.status_code == 401


async def test_get_deliveries_returns_404_for_unknown_event() -> None:
    event_id = uuid.uuid4()
    async with _async_client() as client:
        response = await client.get(
            f"/events/{event_id}/deliveries",
            headers={"X-API-Key": settings.API_KEY},
        )
    assert response.status_code == 404
    assert response.json()["detail"] == "Event not found."


async def test_get_deliveries_rejects_limit_above_max() -> None:
    event_id = uuid.uuid4()
    async with _async_client() as client:
        response = await client.get(
            f"/events/{event_id}/deliveries?limit=500",
            headers={"X-API-Key": settings.API_KEY},
        )
    assert response.status_code == 422


async def test_get_deliveries_returns_empty_list_when_no_attempts() -> None:
    evt_id = uuid.uuid4()
    with SyncSessionFactory.begin() as session:
        session.add(
            Event(
                id=evt_id,
                idempotency_key=f"deliv-empty-{evt_id}",
                event_type="payment.success",
                payload={"amount": 100},
            )
        )

    try:
        async with _async_client() as client:
            response = await client.get(
                f"/events/{evt_id}/deliveries",
                headers={"X-API-Key": settings.API_KEY},
            )
        assert response.status_code == 200
        assert response.json() == {
            "event_id": str(evt_id),
            "event_type": "payment.success",
            "deliveries": [],
            "limit": 50,
            "offset": 0,
            "total_subscriptions": 0,
        }
    finally:
        with SyncSessionFactory.begin() as session:
            session.query(Event).filter_by(id=evt_id).delete()


async def test_get_deliveries_groups_by_subscription_and_orders_attempts() -> None:
    evt_id = uuid.uuid4()
    sub1_id = uuid.uuid4()
    sub2_id = uuid.uuid4()
    secret = "super-secret-value-must-not-leak"
    now = datetime.now(UTC)

    with SyncSessionFactory.begin() as session:
        session.add(
            Event(
                id=evt_id,
                idempotency_key=f"deliv-full-{evt_id}",
                event_type="order.created",
                payload={"order_id": "ord_1"},
            )
        )
        session.add_all(
            [
                Subscription(
                    id=sub1_id,
                    endpoint_url="https://sub1.example.com/hook",
                    event_types=["order.created"],
                    secret=secret,
                    active=True,
                ),
                Subscription(
                    id=sub2_id,
                    endpoint_url="https://sub2.example.com/hook",
                    event_types=["order.created"],
                    secret=secret,
                    active=False,
                ),
            ]
        )
        # Insert out of order to verify attempt_number ordering.
        session.add_all(
            [
                DeliveryAttempt(
                    event_id=evt_id,
                    subscription_id=sub1_id,
                    attempt_number=2,
                    status="success",
                    response_code=200,
                    response_body='{"ok": true}',
                    attempted_at=now,
                    completed_at=now,
                ),
                DeliveryAttempt(
                    event_id=evt_id,
                    subscription_id=sub1_id,
                    attempt_number=1,
                    status="failed",
                    response_code=503,
                    response_body="Service Unavailable",
                    error_detail="HTTP 503: Service Unavailable",
                    attempted_at=now,
                    completed_at=now,
                ),
                DeliveryAttempt(
                    event_id=evt_id,
                    subscription_id=sub2_id,
                    attempt_number=1,
                    status="dead_lettered",
                    response_code=500,
                    response_body="Internal Server Error",
                    error_detail="HTTP 500: Internal Server Error",
                    attempted_at=now,
                    completed_at=now,
                ),
            ]
        )

    try:
        async with _async_client() as client:
            response = await client.get(
                f"/events/{evt_id}/deliveries",
                headers={"X-API-Key": settings.API_KEY},
            )
            page1 = await client.get(
                f"/events/{evt_id}/deliveries?limit=1&offset=0",
                headers={"X-API-Key": settings.API_KEY},
            )
            page2 = await client.get(
                f"/events/{evt_id}/deliveries?limit=1&offset=1",
                headers={"X-API-Key": settings.API_KEY},
            )
            filtered = await client.get(
                f"/events/{evt_id}/deliveries?subscription_id={sub1_id}",
                headers={"X-API-Key": settings.API_KEY},
            )

        assert response.status_code == 200
        assert secret not in response.text

        body = response.json()
        assert body["event_id"] == str(evt_id)
        assert body["event_type"] == "order.created"
        assert body["total_subscriptions"] == 2
        assert body["limit"] == 50
        assert body["offset"] == 0
        assert len(body["deliveries"]) == 2

        by_sub = {item["subscription_id"]: item for item in body["deliveries"]}
        sub1_attempts = by_sub[str(sub1_id)]["attempts"]
        assert [a["attempt_number"] for a in sub1_attempts] == [1, 2]
        assert [a["status"] for a in sub1_attempts] == ["failed", "success"]
        assert sub1_attempts[0]["error_detail"] == "HTTP 503: Service Unavailable"
        assert sub1_attempts[1]["response_body"] == '{"ok": true}'

        sub2_attempts = by_sub[str(sub2_id)]["attempts"]
        assert len(sub2_attempts) == 1
        assert sub2_attempts[0]["status"] == "dead_lettered"
        assert sub2_attempts[0]["response_code"] == 500

        # Pagination: 2 disjoint pages of 1 subscription each
        p1, p2 = page1.json(), page2.json()
        assert p1["total_subscriptions"] == 2
        assert p1["limit"] == 1 and p1["offset"] == 0
        assert p2["limit"] == 1 and p2["offset"] == 1
        assert len(p1["deliveries"]) == 1
        assert len(p2["deliveries"]) == 1
        assert p1["deliveries"][0]["subscription_id"] != p2["deliveries"][0]["subscription_id"]

        # subscription_id filter: returns only sub1 with all its attempts intact
        fb = filtered.json()
        assert fb["total_subscriptions"] == 1
        assert len(fb["deliveries"]) == 1
        assert fb["deliveries"][0]["subscription_id"] == str(sub1_id)
        assert [a["attempt_number"] for a in fb["deliveries"][0]["attempts"]] == [1, 2]
    finally:
        with SyncSessionFactory.begin() as session:
            session.query(DeliveryAttempt).filter_by(event_id=evt_id).delete()
            session.query(Event).filter_by(id=evt_id).delete()
            session.query(Subscription).filter(Subscription.id.in_([sub1_id, sub2_id])).delete(
                synchronize_session=False
            )


async def test_get_deliveries_orders_subscriptions_chronologically() -> None:
    evt_id = uuid.uuid4()
    early_sub = uuid.uuid4()
    late_sub = uuid.uuid4()
    now = datetime.now(UTC)

    with SyncSessionFactory.begin() as session:
        session.add(
            Event(
                id=evt_id,
                idempotency_key=f"deliv-order-{evt_id}",
                event_type="order.created",
                payload={},
            )
        )
        session.add_all(
            [
                Subscription(
                    id=early_sub,
                    endpoint_url="https://early.example.com/hook",
                    event_types=["order.created"],
                    secret="sec",
                ),
                Subscription(
                    id=late_sub,
                    endpoint_url="https://late.example.com/hook",
                    event_types=["order.created"],
                    secret="sec",
                ),
            ]
        )
        session.add_all(
            [
                DeliveryAttempt(
                    event_id=evt_id,
                    subscription_id=late_sub,
                    attempt_number=1,
                    status="success",
                    attempted_at=now,
                    completed_at=now,
                ),
                DeliveryAttempt(
                    event_id=evt_id,
                    subscription_id=early_sub,
                    attempt_number=1,
                    status="success",
                    attempted_at=now - timedelta(seconds=30),
                    completed_at=now - timedelta(seconds=30),
                ),
            ]
        )

    try:
        async with _async_client() as client:
            response = await client.get(
                f"/events/{evt_id}/deliveries",
                headers={"X-API-Key": settings.API_KEY},
            )
        assert response.status_code == 200
        sub_order = [d["subscription_id"] for d in response.json()["deliveries"]]
        assert sub_order == [str(early_sub), str(late_sub)]
    finally:
        with SyncSessionFactory.begin() as session:
            session.query(DeliveryAttempt).filter_by(event_id=evt_id).delete()
            session.query(Event).filter_by(id=evt_id).delete()
            session.query(Subscription).filter(Subscription.id.in_([early_sub, late_sub])).delete(
                synchronize_session=False
            )


def test_subscription_hard_delete_restricted_when_attempts_exist() -> None:
    evt_id = uuid.uuid4()
    sub_id = uuid.uuid4()
    now = datetime.now(UTC)

    with SyncSessionFactory.begin() as session:
        session.add(
            Event(
                id=evt_id,
                idempotency_key=f"fk-restrict-{evt_id}",
                event_type="order.created",
                payload={},
            )
        )
        session.add(
            Subscription(
                id=sub_id,
                endpoint_url="https://restrict.example.com/hook",
                event_types=["order.created"],
                secret="sec",
            )
        )
        session.add(
            DeliveryAttempt(
                event_id=evt_id,
                subscription_id=sub_id,
                attempt_number=1,
                status="success",
                attempted_at=now,
                completed_at=now,
            )
        )

    try:
        with pytest.raises(IntegrityError):
            with SyncSessionFactory.begin() as session:
                session.query(Subscription).filter_by(id=sub_id).delete()
    finally:
        with SyncSessionFactory.begin() as session:
            session.query(DeliveryAttempt).filter_by(event_id=evt_id).delete()
            session.query(Event).filter_by(id=evt_id).delete()
            session.query(Subscription).filter_by(id=sub_id).delete()
