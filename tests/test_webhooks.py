from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient

from app.schemas import CallStatusEventIn
from app.service import ingest_call_status_event


def _event(
    event_id: str,
    call_id: str,
    status: str,
    timestamp: str,
    metadata: dict | None = None,
) -> dict:
    return {
        "event_id": event_id,
        "call_id": call_id,
        "status": status,
        "timestamp": timestamp,
        "metadata": metadata or {},
    }


def test_health_endpoint(client: TestClient) -> None:
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_in_order_call_lifecycle(client: TestClient) -> None:
    events = [
        _event("evt_1", "call_100", "initiated", "2024-01-15T10:00:00Z", {"provider": "twilio"}),
        _event("evt_2", "call_100", "ringing", "2024-01-15T10:00:02Z"),
        _event("evt_3", "call_100", "in-progress", "2024-01-15T10:00:05Z"),
        _event("evt_4", "call_100", "completed", "2024-01-15T10:02:00Z", {"duration_sec": 115}),
    ]

    for payload in events:
        resp = client.post("/webhooks/call-status", json=payload)
        assert resp.status_code == 200
        body = resp.json()
        assert body["outcome"] == "applied"
        assert body["applied"] is True
        assert body["call"]["status"] == payload["status"]

    state_resp = client.get("/calls/call_100")
    assert state_resp.status_code == 200
    state = state_resp.json()
    assert state["call_id"] == "call_100"
    assert state["status"] == "completed"
    assert state["last_event_id"] == "evt_4"
    assert state["metadata"] == {"duration_sec": 115}

    history_resp = client.get("/calls/call_100/events")
    assert history_resp.status_code == 200
    assert [e["event_id"] for e in history_resp.json()] == ["evt_1", "evt_2", "evt_3", "evt_4"]


def test_duplicate_event_is_ignored_idempotently(client: TestClient) -> None:
    payload = _event(
        "evt_dup_1",
        "call_dup",
        "in-progress",
        "2024-01-15T10:10:00Z",
        {"attempt": 1},
    )

    first = client.post("/webhooks/call-status", json=payload)
    assert first.status_code == 200
    assert first.json()["outcome"] == "applied"
    assert first.json()["applied"] is True

    second = client.post("/webhooks/call-status", json=payload)
    assert second.status_code == 200
    assert second.json()["outcome"] == "duplicate"
    assert second.json()["applied"] is False
    assert second.json()["call"]["status"] == "in-progress"
    assert second.json()["call"]["last_event_id"] == "evt_dup_1"

    events = client.get("/calls/call_dup/events").json()
    assert len(events) == 1


def test_out_of_order_completed_before_in_progress(client: TestClient) -> None:
    # Terminal event arrives first.
    completed = _event(
        "evt_done",
        "call_ooo",
        "completed",
        "2024-01-15T10:30:00Z",
        {"duration_sec": 42},
    )
    resp1 = client.post("/webhooks/call-status", json=completed)
    assert resp1.status_code == 200
    assert resp1.json()["outcome"] == "applied"

    # Earlier lifecycle event arrives later (even with a skewed later timestamp).
    late_in_progress = _event(
        "evt_late_inprog",
        "call_ooo",
        "in-progress",
        "2024-01-15T10:30:05Z",
        {"note": "clock-skewed late webhook"},
    )
    resp2 = client.post("/webhooks/call-status", json=late_in_progress)
    assert resp2.status_code == 200
    body2 = resp2.json()
    assert body2["outcome"] == "ignored_stale"
    assert body2["applied"] is False
    assert body2["call"]["status"] == "completed"
    assert body2["call"]["last_event_id"] == "evt_done"
    assert body2["call"]["metadata"] == {"duration_sec": 42}

    # Querying the call still returns completed, while audit log retains both events.
    state = client.get("/calls/call_ooo").json()
    assert state["status"] == "completed"
    assert state["last_event_id"] == "evt_done"

    history = client.get("/calls/call_ooo/events").json()
    assert len(history) == 2
    assert {e["event_id"] for e in history} == {"evt_done", "evt_late_inprog"}


def test_reverse_order_delivery_converges_to_terminal_state(client: TestClient) -> None:
    reversed_events = [
        _event("evt_r4", "call_rev", "failed", "2024-01-15T11:00:30Z", {"reason": "no-answer"}),
        _event("evt_r3", "call_rev", "in-progress", "2024-01-15T11:00:20Z"),
        _event("evt_r2", "call_rev", "ringing", "2024-01-15T11:00:10Z"),
        _event("evt_r1", "call_rev", "initiated", "2024-01-15T11:00:00Z"),
    ]

    outcomes = [
        client.post("/webhooks/call-status", json=e).json()["outcome"] for e in reversed_events
    ]
    assert outcomes == ["applied", "ignored_stale", "ignored_stale", "ignored_stale"]

    state = client.get("/calls/call_rev").json()
    assert state["status"] == "failed"
    assert state["last_event_id"] == "evt_r4"
    assert state["metadata"] == {"reason": "no-answer"}


def test_same_rank_tie_breaking_is_deterministic_across_orders(client: TestClient) -> None:
    # Same rank (4) with different timestamps: newer timestamp wins regardless of arrival order.
    e_earlier = _event("evt_t1", "call_tie_ts", "failed", "2024-01-15T12:00:00Z")
    e_later = _event("evt_t2", "call_tie_ts", "completed", "2024-01-15T12:00:01Z")

    assert client.post("/webhooks/call-status", json=e_later).json()["outcome"] == "applied"
    assert client.post("/webhooks/call-status", json=e_earlier).json()["outcome"] == "ignored_stale"
    assert client.get("/calls/call_tie_ts").json()["status"] == "completed"

    # Same rank AND identical timestamp: lexicographically higher event_id wins deterministically.
    e_a = _event("evt_a", "call_tie_id", "completed", "2024-01-15T12:05:00Z")
    e_b = _event("evt_b", "call_tie_id", "failed", "2024-01-15T12:05:00Z")

    assert client.post("/webhooks/call-status", json=e_b).json()["outcome"] == "applied"
    assert client.post("/webhooks/call-status", json=e_a).json()["outcome"] == "ignored_stale"
    assert client.get("/calls/call_tie_id").json()["last_event_id"] == "evt_b"


def test_concurrent_duplicate_and_out_of_order_deliveries(test_session_factory) -> None:
    """Verify PostgreSQL row-level locking handles concurrent bursts cleanly."""
    burst = [
        CallStatusEventIn(**_event("evt_c1", "call_conc", "initiated", "2024-01-15T13:00:00Z")),
        CallStatusEventIn(**_event("evt_c2", "call_conc", "ringing", "2024-01-15T13:00:01Z")),
        CallStatusEventIn(**_event("evt_c3", "call_conc", "in-progress", "2024-01-15T13:00:02Z")),
        CallStatusEventIn(**_event("evt_c4", "call_conc", "completed", "2024-01-15T13:00:10Z")),
        # Intentional duplicates in the same concurrent burst.
        CallStatusEventIn(**_event("evt_c4", "call_conc", "completed", "2024-01-15T13:00:10Z")),
        CallStatusEventIn(**_event("evt_c4", "call_conc", "completed", "2024-01-15T13:00:10Z")),
        CallStatusEventIn(**_event("evt_c2", "call_conc", "ringing", "2024-01-15T13:00:01Z")),
    ]

    def _deliver(ev: CallStatusEventIn):
        with test_session_factory() as db:
            return ingest_call_status_event(db, ev)

    with ThreadPoolExecutor(max_workers=7) as pool:
        results = list(pool.map(_deliver, burst))

    duplicate_count = sum(1 for r in results if r.outcome.value == "duplicate")
    assert duplicate_count == 3

    with test_session_factory() as db:
        from app.service import get_call_state, list_call_events

        final_state = get_call_state(db, "call_conc")
        assert final_state is not None
        assert final_state.status.value == "completed"
        assert final_state.last_event_id == "evt_c4"

        events = list_call_events(db, "call_conc")
        assert events is not None
        assert len(events) == 4


def test_unknown_call_returns_404(client: TestClient) -> None:
    assert client.get("/calls/does_not_exist").status_code == 404
    assert client.get("/calls/does_not_exist/events").status_code == 404


def test_invalid_payload_validation(client: TestClient) -> None:
    bad_status = _event("evt_bad1", "call_bad", "unknown-status", "2024-01-15T10:00:00Z")
    assert client.post("/webhooks/call-status", json=bad_status).status_code == 422

    naive_ts = _event("evt_bad2", "call_bad", "initiated", "2024-01-15T10:00:00")
    assert client.post("/webhooks/call-status", json=naive_ts).status_code == 422
