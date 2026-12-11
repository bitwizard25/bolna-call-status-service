from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models import CallStatus


class WebhookOutcome(StrEnum):
    APPLIED = "applied"
    DUPLICATE = "duplicate"
    IGNORED_STALE = "ignored_stale"


class CallStatusEventIn(BaseModel):
    event_id: str = Field(..., min_length=1, max_length=255)
    call_id: str = Field(..., min_length=1, max_length=255)
    status: CallStatus
    timestamp: datetime
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("event_id", "call_id")
    @classmethod
    def strip_and_require_non_blank(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("must not be empty or whitespace")
        return cleaned

    @field_validator("timestamp")
    @classmethod
    def normalize_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("timestamp must include timezone information (e.g. Z or +00:00)")
        return value.astimezone(timezone.utc)


class CallStateOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    call_id: str
    status: CallStatus
    last_event_id: str
    last_event_timestamp: datetime
    metadata: dict[str, Any]
    updated_at: datetime


class CallEventOut(BaseModel):
    event_id: str
    call_id: str
    status: CallStatus
    timestamp: datetime
    metadata: dict[str, Any]
    received_at: datetime


class WebhookAckOut(BaseModel):
    event_id: str
    call_id: str
    outcome: WebhookOutcome
    applied: bool
    call: CallStateOut
