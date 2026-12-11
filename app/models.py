from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, SmallInteger, Text, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base


class CallStatus(StrEnum):
    INITIATED = "initiated"
    RINGING = "ringing"
    IN_PROGRESS = "in-progress"
    COMPLETED = "completed"
    FAILED = "failed"


STATUS_RANK: dict[CallStatus, int] = {
    CallStatus.INITIATED: 1,
    CallStatus.RINGING: 2,
    CallStatus.IN_PROGRESS: 3,
    CallStatus.COMPLETED: 4,
    CallStatus.FAILED: 4,
}


def rank_for_status(status: CallStatus) -> int:
    return STATUS_RANK[status]


VALID_STATUS_SQL = ", ".join(f"'{s.value}'" for s in CallStatus)


class CallEvent(Base):
    """Append-only idempotent ledger of every unique webhook event received."""

    __tablename__ = "call_events"

    event_id: Mapped[str] = mapped_column(Text, primary_key=True)
    call_id: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    status_rank: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    event_timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    payload_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSONB,
        nullable=False,
        default=dict,
    )
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    __table_args__ = (
        CheckConstraint(f"status IN ({VALID_STATUS_SQL})", name="ck_call_events_valid_status"),
        CheckConstraint("status_rank BETWEEN 1 AND 4", name="ck_call_events_valid_rank"),
        Index("idx_call_events_call_id_ts", "call_id", "event_timestamp", "event_id"),
    )


class Call(Base):
    """Materialized current state per call for O(1) lookups."""

    __tablename__ = "calls"

    call_id: Mapped[str] = mapped_column(Text, primary_key=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    status_rank: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    last_event_id: Mapped[str] = mapped_column(
        Text,
        ForeignKey("call_events.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    last_event_timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    payload_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSONB,
        nullable=False,
        default=dict,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    __table_args__ = (
        CheckConstraint(f"status IN ({VALID_STATUS_SQL})", name="ck_calls_valid_status"),
        CheckConstraint("status_rank BETWEEN 1 AND 4", name="ck_calls_valid_rank"),
    )
