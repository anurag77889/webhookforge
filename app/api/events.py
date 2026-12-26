"""Inbound event API routes."""

import asyncio
import uuid
from typing import Annotated

import structlog
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Response, status
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import require_api_key
from app.database import get_db
from app.models.outbox import OutboxRecord
from app.schemas.delivery import EventDeliveriesResponse
from app.schemas.event import EventAcceptedResponse, EventCreate, EventDuplicateResponse
from app.services.events import get_event_deliveries, ingest_event
from app.tasks.dispatch import dispatch_event

logger = structlog.get_logger()

router = APIRouter(prefix="/events", tags=["events"])
DatabaseSession = Annotated[AsyncSession, Depends(get_db)]
WriteAuthorized = Annotated[None, Depends(require_api_key)]


@router.post("", response_model=EventAcceptedResponse | EventDuplicateResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_event(event_input: EventCreate, session: DatabaseSession, _: WriteAuthorized, response: Response, idempotency_key: Annotated[str | None, Header()] = None) -> EventAcceptedResponse | EventDuplicateResponse:
    if not idempotency_key:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Idempotency-Key header is required.")
    result = await ingest_event(session, idempotency_key=idempotency_key, event_type=event_input.event_type, payload=event_input.payload)
    if not result.created:
        response.status_code = status.HTTP_200_OK
        return EventDuplicateResponse(event_id=result.event_id)
    try:
        await asyncio.wait_for(asyncio.to_thread(dispatch_event.delay, str(result.event_id)), timeout=2.0)
    except Exception as exc:
        logger.warning(
            "event_dispatch_enqueue_failed",
            event_id=str(result.event_id),
            error=str(exc),
        )
        try:
            await session.execute(
                update(OutboxRecord)
                .where(OutboxRecord.event_id == result.event_id)
                .values(last_error=str(exc)[:1000])
            )
            await session.commit()
        except Exception:
            await session.rollback()
    return EventAcceptedResponse(event_id=result.event_id, status="queued", subscriptions_notified=result.subscriptions_notified)


@router.get("/{event_id}/deliveries", response_model=EventDeliveriesResponse)
async def list_event_deliveries(
    event_id: uuid.UUID,
    session: DatabaseSession,
    _: WriteAuthorized,
    subscription_id: Annotated[uuid.UUID | None, Query()] = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> EventDeliveriesResponse:
    deliveries = await get_event_deliveries(session, event_id, subscription_id, limit, offset)
    if deliveries is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Event not found.")
    return deliveries
