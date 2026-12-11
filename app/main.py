from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, status
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.config import get_settings
from app.db import get_db, init_db
from app.schemas import CallEventOut, CallStateOut, CallStatusEventIn, WebhookAckOut
from app.service import get_call_state, ingest_call_status_event, list_call_events

settings = get_settings()
logging.basicConfig(
    level=getattr(logging, settings.log_level, logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("bolna.webhooks")


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    init_db()
    yield


app = FastAPI(
    title="Bolna Call Status Service",
    version="0.1.0",
    description="Idempotent, out-of-order-safe telephony call status webhook service.",
    lifespan=lifespan,
)


@app.get("/health", tags=["health"])
def health(db: Session = Depends(get_db)) -> dict[str, str]:
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post(
    "/webhooks/call-status",
    response_model=WebhookAckOut,
    status_code=status.HTTP_200_OK,
    tags=["webhooks"],
)
def receive_call_status_webhook(
    event: CallStatusEventIn,
    db: Session = Depends(get_db),
) -> WebhookAckOut:
    result = ingest_call_status_event(db, event)
    logger.info(
        "webhook processed event_id=%s call_id=%s status=%s outcome=%s current_status=%s",
        event.event_id,
        event.call_id,
        event.status.value,
        result.outcome.value,
        result.call.status.value,
    )
    return result


@app.get(
    "/calls/{call_id}",
    response_model=CallStateOut,
    tags=["calls"],
)
def read_call_state(
    call_id: str,
    db: Session = Depends(get_db),
) -> CallStateOut:
    call = get_call_state(db, call_id)
    if call is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Call '{call_id}' not found",
        )
    return call


@app.get(
    "/calls/{call_id}/events",
    response_model=list[CallEventOut],
    tags=["calls"],
)
def read_call_events(
    call_id: str,
    db: Session = Depends(get_db),
) -> list[CallEventOut]:
    events = list_call_events(db, call_id)
    if events is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Call '{call_id}' not found",
        )
    return events
