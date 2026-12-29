"""Atomic event ingestion and recoverable dispatch handoff."""

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import structlog
from sqlalchemy import distinct, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.delivery_attempt import DeliveryAttempt
from app.models.dlq_record import DLQRecord
from app.models.event import Event
from app.models.outbox import OutboxRecord
from app.models.subscription import Subscription
from app.schemas.delivery import (
    DeliveryAttemptResponse,
    EventDeliveriesResponse,
    ReplayResponse,
    SubscriptionDeliveriesResponse,
)

logger = structlog.get_logger()


class DLQRecordNotFoundError(LookupError):
    """Raised when no DLQ record exists for an event/subscription pair."""


class DLQAlreadyReplayedError(ValueError):
    """Raised when attempting to replay an already-replayed DLQ record."""


class SubscriptionInactiveForReplayError(ValueError):
    """Raised when attempting to replay a DLQ record for an inactive subscription."""


@dataclass(frozen=True)
class IngestedEvent:
    event_id: uuid.UUID
    created: bool
    subscriptions_notified: int = 0


async def ingest_event(session: AsyncSession, *, idempotency_key: str, event_type: str, payload: dict[str, Any]) -> IngestedEvent:
    """Create an event once and write its dispatch record in the same transaction."""
    statement = (
        pg_insert(Event)
        .values(idempotency_key=idempotency_key, event_type=event_type, payload=payload)
        .on_conflict_do_nothing(index_elements=["idempotency_key"])
        .returning(Event.id)
    )
    event_id = (await session.execute(statement)).scalar_one_or_none()
    if event_id is None:
        existing_event_id = await session.scalar(select(Event.id).where(Event.idempotency_key == idempotency_key))
        if existing_event_id is None:  # pragma: no cover
            raise RuntimeError("idempotency conflict did not return an existing event")
        return IngestedEvent(event_id=existing_event_id, created=False)

    subscription_count = await session.scalar(
        select(func.count(Subscription.id)).where(
            Subscription.active.is_(True), Subscription.event_types.contains([event_type])
        )
    )
    session.add(OutboxRecord(event_id=event_id, topic="event.received", payload={"event_id": str(event_id), "event_type": event_type}))
    await session.commit()
    logger.info("event_ingested", event_id=str(event_id), event_type=event_type, status="queued")
    return IngestedEvent(event_id=event_id, created=True, subscriptions_notified=subscription_count or 0)


async def get_event_deliveries(
    session: AsyncSession, 
    event_id: uuid.UUID,
    subscription_id: uuid.UUID | None = None,
    limit: int = 50,
    offset: int = 0
) -> EventDeliveriesResponse | None:
    """Return delivery attempts for *event_id*, grouped by subscription."""
    event = await session.get(Event, event_id)
    if event is None:
        return None
    
    filters = [DeliveryAttempt.event_id == event_id]
    if subscription_id is not None:
        filters.append(DeliveryAttempt.subscription_id == subscription_id)
    
    total_subscriptions = (
        await session.scalar(
            select(func.count(distinct(DeliveryAttempt.subscription_id))).where(*filters)
        )
    ) or 0

    page_sub_ids = list(
        await session.scalars(
            select(DeliveryAttempt.subscription_id)
            .where(*filters)
            .group_by(DeliveryAttempt.subscription_id)
            .order_by(func.min(DeliveryAttempt.attempted_at), DeliveryAttempt.subscription_id)
            .limit(limit)
            .offset(offset)
        )
    )
    if not page_sub_ids:
        return EventDeliveriesResponse(
            event_id=event.id,
            event_type=event.event_type,
            deliveries=[],
            total_subscriptions=total_subscriptions,
            limit=limit,
            offset=offset,
        )

    statement = (
        select(DeliveryAttempt, Subscription.endpoint_url)
        .join(Subscription, Subscription.id == DeliveryAttempt.subscription_id)
        .where(DeliveryAttempt.event_id == event_id, DeliveryAttempt.subscription_id.in_(page_sub_ids))
        .order_by(DeliveryAttempt.subscription_id, DeliveryAttempt.attempt_number)
    )
    rows = (await session.execute(statement)).all()

    grouped: dict[uuid.UUID, SubscriptionDeliveriesResponse] = {}
    for attempt, endpoint_url in rows:
        entry = grouped.get(attempt.subscription_id)
        if entry is None:
            entry = SubscriptionDeliveriesResponse(
                subscription_id=attempt.subscription_id,
                endpoint_url=endpoint_url,
                attempts=[],
            )
            grouped[attempt.subscription_id] = entry
        entry.attempts.append(DeliveryAttemptResponse.model_validate(attempt))

    return EventDeliveriesResponse(
        event_id=event.id,
        event_type=event.event_type,
        deliveries=[grouped[sub_id] for sub_id in page_sub_ids if sub_id in grouped],
        total_subscriptions=total_subscriptions,
        limit=limit,
        offset=offset,
    )


async def replay_dlq_event(
    session: AsyncSession,
    event_id: uuid.UUID,
    subscription_id: uuid.UUID,
) -> ReplayResponse:
    """Atomically claim a DLQ record for manual replay."""
    dlq_record = await session.scalar(
        select(DLQRecord)
        .where(
            DLQRecord.event_id == event_id,
            DLQRecord.subscription_id == subscription_id,
        )
        .with_for_update()
    )
    if dlq_record is None:
        raise DLQRecordNotFoundError("DLQ record not found for this event and subscription.")
    if dlq_record.replayed_at is not None:
        raise DLQAlreadyReplayedError("DLQ record has already been replayed.")

    active = await session.scalar(
        select(Subscription.active).where(Subscription.id == subscription_id)
    )
    if not active:
        raise SubscriptionInactiveForReplayError("Cannot replay delivery for an inactive subscription.")

    attempt_offset = (
        await session.scalar(
            select(func.coalesce(func.max(DeliveryAttempt.attempt_number), 0)).where(
                DeliveryAttempt.event_id == event_id,
                DeliveryAttempt.subscription_id == subscription_id,
            )
        )
        or 0
    )

    replayed_at = datetime.now(UTC)
    dlq_record.replayed_at = replayed_at
    await session.commit()

    return ReplayResponse(
        event_id=event_id,
        subscription_id=subscription_id,
        status="queued",
        attempt_offset=attempt_offset,
        replayed_at=replayed_at,
    )


async def reset_dlq_replayed_at(
    session: AsyncSession,
    event_id: uuid.UUID,
    subscription_id: uuid.UUID,
) -> None:
    """Revert ``replayed_at`` when broker enqueue fails after claiming a replay."""
    await session.execute(
        update(DLQRecord)
        .where(
            DLQRecord.event_id == event_id,
            DLQRecord.subscription_id == subscription_id,
        )
        .values(replayed_at=None)
    )
    await session.commit()
