"""Celery task that delivers a webhook to a single subscriber endpoint."""

import uuid

import httpx
import structlog
from celery import Task

from app.celery_app import celery_app
from app.config import settings
from app.services.backoff import backoff_seconds
from app.services.delivery import (
    DeliveryTargetMissingError,
    SubscriptionInactiveError,
    build_signed_request,
    is_subscription_active,
    move_to_dlq,
    publish_status_update,
    record_attempt,
)
from app.services.egress import EgressResolutionError, EgressValidationError, validate_egress_url

logger = structlog.get_logger()


@celery_app.task(
    bind=True,
    max_retries=settings.MAX_DELIVERY_RETRIES,
    name="webhookforge.deliver_webhook",
)
def deliver_webhook(
    self: Task,
    event_id: str,
    subscription_id: str,
    attempt_offset: int = 0,
) -> None:
    """POST an event payload to a subscriber endpoint.

    On failure the task retries with exponential backoff + jitter. When the
    final allowed attempt fails, the delivery is moved to the dead-letter
    queue.

    The retry budget is checked *before* calling ``self.retry``: once retries
    are exhausted, Celery's ``retry(exc=...)`` re-raises ``exc`` instead of
    ``MaxRetriesExceededError``, so catching that error would never reach the
    dead-letter path.
    """
    attempt_number = attempt_offset + self.request.retries + 1
    log = logger.bind(
        event_id=event_id,
        subscription_id=subscription_id,
        attempt=attempt_number,
    )
    log.info("delivery_attempt_started")

    try:
        endpoint_url, headers, payload_bytes = build_signed_request(event_id, subscription_id)
    except (DeliveryTargetMissingError, SubscriptionInactiveError) as exc:
        log.warning("delivery_skipped", reason=str(exc))
        publish_status_update(event_id, subscription_id, "skipped", attempt_number=attempt_number)
        return
    
    response_code: int | None = None
    response_body: str | None = None

    try:
        validate_egress_url(endpoint_url, allow_private=settings.ALLOW_PRIVATE_EGRESS)
        if not is_subscription_active(subscription_id):
            log.warning("delivery_skipped", reason=f"Subscription {subscription_id} is inactive")
            publish_status_update(event_id, subscription_id, "skipped", attempt_number=attempt_number)
            return
        with httpx.Client(
            timeout=settings.DELIVERY_TIMEOUT_SECONDS,
            follow_redirects=False,
        ) as client:
            response = client.post(endpoint_url, headers=headers, content=payload_bytes)
    except EgressValidationError as exc:
        error_detail = str(exc)
        attempt_id = record_attempt(
            event_id,
            subscription_id,
            attempt_number=attempt_number,
            status="failed",
            error_detail=error_detail,
        )
        _dead_letter(
            event_id,
            subscription_id,
            attempt_number=attempt_number,
            reason=error_detail,
            final_attempt_id=attempt_id,
            response_code=None,
            log=log,
        )
        return
    except (httpx.RequestError, EgressResolutionError) as exc:
        # Network-level failure (connection refused, DNS error, timeout).
        failure: Exception = exc
        error_detail = str(exc)
    else:
        response_code = response.status_code
        response_body = response.text[:1000]
        if response.is_success:
            record_attempt(
                event_id,
                subscription_id,
                attempt_number=attempt_number,
                status="success",
                response_code=response_code,
                response_body=response_body,
            )
            publish_status_update(
                event_id, subscription_id, "success",
                response_code=response_code,
                attempt_number=attempt_number,
            )
            log.info("delivery_success", response_code=response_code)
            return

        error_detail = f"HTTP {response.status_code}: {response.text[:200]}"
        failure = httpx.HTTPStatusError(
            error_detail, request=response.request, response=response
        )

    attempt_id = record_attempt(
        event_id,
        subscription_id,
        attempt_number=attempt_number,
        status="failed",
        response_code=response_code,
        response_body=response_body,
        error_detail=error_detail,
    )

    max_retries = self.max_retries
    if max_retries is not None and self.request.retries >= max_retries:
        _dead_letter(
            event_id,
            subscription_id,
            attempt_number=attempt_number,
            reason=error_detail,
            final_attempt_id=attempt_id,
            response_code=response_code,
            log=log,
        )
        return

    publish_status_update(
        event_id, subscription_id, "failed",
        response_code=response_code,
        attempt_number=attempt_number,
    )
    log.warning(
        "delivery_failed",
        error=error_detail,
        retries_remaining=None if max_retries is None else max_retries - self.request.retries,
    )
    raise self.retry(exc=failure, countdown=backoff_seconds(self.request.retries))


def _dead_letter(
    event_id: str,
    subscription_id: str,
    *,
    attempt_number: int,
    reason: str,
    final_attempt_id: uuid.UUID,
    response_code: int | None,
    log: structlog.stdlib.BoundLogger,
) -> None:
    """Move a delivery to the dead-letter queue after its final failed attempt.

    ``move_to_dlq`` marks the already-recorded final attempt as
    ``dead_lettered`` in place, so its response code and body are preserved.
    """
    move_to_dlq(
        event_id,
        subscription_id,
        reason=reason,
        final_attempt_id=final_attempt_id,
    )
    publish_status_update(
        event_id, subscription_id, "dead_lettered",
        response_code=response_code,
        attempt_number=attempt_number,
    )
    log.error("delivery_dead_lettered", reason=reason)
