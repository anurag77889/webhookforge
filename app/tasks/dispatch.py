"""Celery task that consumes durable event-dispatch records."""

import uuid
from datetime import UTC, datetime, timedelta

import structlog
from sqlalchemy import or_, select

from app.celery_app import celery_app
from app.database import SyncSessionFactory
from app.models.event import Event
from app.models.outbox import OutboxRecord
from app.models.subscription import Subscription

logger = structlog.get_logger()


@celery_app.task(name="webhookforge.dispatch_event")
def dispatch_event(event_id: str) -> int:
    """Resolve eligible subscribers, enqueue a delivery task for each, and
    mark the outbox record dispatched."""
    from app.tasks.deliver import deliver_webhook

    parsed_event_id = uuid.UUID(event_id)
    with SyncSessionFactory.begin() as session:
        outbox_record = session.scalar(select(OutboxRecord).where(OutboxRecord.event_id == parsed_event_id).with_for_update())
        if outbox_record is None or outbox_record.dispatched_at is not None:
            return 0
        event = session.get(Event, parsed_event_id)
        if event is None:  # pragma: no cover
            return 0
        subscription_ids = session.scalars(
            select(Subscription.id).where(
                Subscription.active.is_(True), Subscription.event_types.contains([event.event_type])
            )
        ).all()
        for sub_id in subscription_ids:
            deliver_webhook.delay(str(event_id), str(sub_id))
        outbox_record.dispatch_attempts += 1
        outbox_record.dispatched_at = datetime.now(UTC)
        outbox_record.next_attempt_at = None
        outbox_record.last_error = None
    logger.info("event_dispatch_completed", event_id=event_id, subscriptions=len(subscription_ids), status="queued")
    return len(subscription_ids)


@celery_app.task(name="webhookforge.sweep_undispatched_outbox")
def sweep_undispatched_outbox(
    batch_size: int = 100,
    min_age_seconds: int = 10,
    lease_seconds: int = 60,
    max_attempts: int = 5,
) -> int:
    """Re-enqueue stale outbox records that were committed but not dispatched."""
    now = datetime.now(UTC)
    cutoff = now - timedelta(seconds=min_age_seconds)
    lease_until = now + timedelta(seconds=lease_seconds)
    with SyncSessionFactory.begin() as session:
        rows = session.scalars(
            select(OutboxRecord)
            .where(
                OutboxRecord.dispatch_attempts < max_attempts,
                OutboxRecord.dispatched_at.is_(None),
                OutboxRecord.created_at <= cutoff,
                or_(
                    OutboxRecord.next_attempt_at.is_(None),
                    OutboxRecord.next_attempt_at <= now,
                ),
            )
            .order_by(OutboxRecord.next_attempt_at.asc().nulls_first(), OutboxRecord.created_at)
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        ).all()

        event_ids = []
        for row in rows:
            event_ids.append(row.event_id)
            row.next_attempt_at = lease_until
            row.dispatch_attempts += 1

    enqueued = 0
    for event_id in event_ids:
        dispatch_event.delay(str(event_id))
        enqueued += 1

    if enqueued:
        logger.info("outbox_sweeper_enqueued", count=enqueued)
    return enqueued
