from __future__ import annotations

from sqlalchemy import and_, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models import Call, CallEvent, CallStatus, rank_for_status
from app.schemas import CallEventOut, CallStateOut, CallStatusEventIn, WebhookAckOut, WebhookOutcome


def _to_call_state(call: Call) -> CallStateOut:
    return CallStateOut(
        call_id=call.call_id,
        status=CallStatus(call.status),
        last_event_id=call.last_event_id,
        last_event_timestamp=call.last_event_timestamp,
        metadata=call.payload_metadata,
        updated_at=call.updated_at,
    )


def ingest_call_status_event(db: Session, event: CallStatusEventIn) -> WebhookAckOut:
    """Persist a webhook event idempotently and advance materialized call state if newer.

    Concurrency & ordering guarantees (PostgreSQL):
    1. `INSERT INTO call_events ... ON CONFLICT (event_id) DO NOTHING` guarantees
       each `event_id` is processed at most once. Under READ COMMITTED, a concurrent
       duplicate blocks until the first transaction commits, then sees no returned row
       and reads the committed call state.
    2. `INSERT INTO calls ... ON CONFLICT (call_id) DO UPDATE ... WHERE (...)`
       applies a strict total order on `(status_rank, event_timestamp, event_id)`
       atomically under PostgreSQL's row lock on `call_id`, so any arrival permutation
       converges to the exact same state without lost updates.
    """
    status_rank = rank_for_status(event.status)

    insert_event_stmt = (
        pg_insert(CallEvent)
        .values(
            event_id=event.event_id,
            call_id=event.call_id,
            status=event.status.value,
            status_rank=status_rank,
            event_timestamp=event.timestamp,
            payload_metadata=event.metadata,
        )
        .on_conflict_do_nothing(index_elements=[CallEvent.event_id])
        .returning(CallEvent.event_id)
    )
    inserted_event_id = db.execute(insert_event_stmt).scalar_one_or_none()

    if inserted_event_id is None:
        existing_event = db.get(CallEvent, event.event_id)
        target_call_id = existing_event.call_id if existing_event else event.call_id
        call = db.get(Call, target_call_id)
        db.commit()
        if call is None:
            raise RuntimeError(
                f"Call '{target_call_id}' missing for already-recorded event '{event.event_id}'"
            )
        return WebhookAckOut(
            event_id=event.event_id,
            call_id=call.call_id,
            outcome=WebhookOutcome.DUPLICATE,
            applied=False,
            call=_to_call_state(call),
        )

    calls_table = Call.__table__
    upsert_stmt = pg_insert(calls_table).values(
        call_id=event.call_id,
        status=event.status.value,
        status_rank=status_rank,
        last_event_id=event.event_id,
        last_event_timestamp=event.timestamp,
        metadata=event.metadata,
    )
    excluded = upsert_stmt.excluded

    should_advance = or_(
        excluded.status_rank > calls_table.c.status_rank,
        and_(
            excluded.status_rank == calls_table.c.status_rank,
            excluded.last_event_timestamp > calls_table.c.last_event_timestamp,
        ),
        and_(
            excluded.status_rank == calls_table.c.status_rank,
            excluded.last_event_timestamp == calls_table.c.last_event_timestamp,
            excluded.last_event_id > calls_table.c.last_event_id,
        ),
    )

    upsert_stmt = (
        upsert_stmt.on_conflict_do_update(
            index_elements=[calls_table.c.call_id],
            set_={
                "status": excluded.status,
                "status_rank": excluded.status_rank,
                "last_event_id": excluded.last_event_id,
                "last_event_timestamp": excluded.last_event_timestamp,
                "metadata": excluded.metadata,
                "updated_at": func.now(),
            },
            where=should_advance,
        )
        .returning(calls_table.c.call_id)
    )

    applied_call_id = db.execute(upsert_stmt).scalar_one_or_none()
    db.commit()

    call = db.get(Call, event.call_id)
    if call is None:
        raise RuntimeError(f"Call '{event.call_id}' not found after upsert")

    applied = applied_call_id is not None
    return WebhookAckOut(
        event_id=event.event_id,
        call_id=call.call_id,
        outcome=WebhookOutcome.APPLIED if applied else WebhookOutcome.IGNORED_STALE,
        applied=applied,
        call=_to_call_state(call),
    )


def get_call_state(db: Session, call_id: str) -> CallStateOut | None:
    call = db.get(Call, call_id)
    if call is None:
        return None
    return _to_call_state(call)


def list_call_events(db: Session, call_id: str) -> list[CallEventOut] | None:
    call = db.get(Call, call_id)
    if call is None:
        return None

    stmt = (
        select(CallEvent)
        .where(CallEvent.call_id == call_id)
        .order_by(CallEvent.event_timestamp.asc(), CallEvent.event_id.asc())
    )
    events = db.execute(stmt).scalars().all()
    return [
        CallEventOut(
            event_id=row.event_id,
            call_id=row.call_id,
            status=CallStatus(row.status),
            timestamp=row.event_timestamp,
            metadata=row.payload_metadata,
            received_at=row.received_at,
        )
        for row in events
    ]
