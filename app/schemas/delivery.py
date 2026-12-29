"""Response contracts for event delivery history."""

import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict


class DeliveryAttemptResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    attempt_number: int
    status: str
    response_code: int | None = None
    response_body: str | None = None
    error_detail: str | None = None
    attempted_at: datetime
    completed_at: datetime | None = None


class SubscriptionDeliveriesResponse(BaseModel):
    subscription_id: uuid.UUID
    endpoint_url: str
    attempts: list[DeliveryAttemptResponse]


class EventDeliveriesResponse(BaseModel):
    event_id: uuid.UUID
    event_type: str
    deliveries: list[SubscriptionDeliveriesResponse]
    limit: int
    offset: int
    total_subscriptions: int


class ReplayRequest(BaseModel):
    subscription_id: uuid.UUID


class ReplayResponse(BaseModel):
    event_id: uuid.UUID
    subscription_id: uuid.UUID
    status: str = "queued"
    attempt_offset: int
    replayed_at: datetime
