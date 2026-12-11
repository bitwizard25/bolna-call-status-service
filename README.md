# Bolna Call Status Webhook Service

A small FastAPI + PostgreSQL service that ingests telephony call-status webhooks, deduplicates retries, resolves out-of-order arrivals deterministically, and serves each call's current state.

## Quick Start

Start both PostgreSQL and the API with one command:

```bash
docker compose up --build
```

The service listens on `http://localhost:8000` (interactive OpenAPI docs at `http://localhost:8000/docs`).

### Quick Smoke Test

```bash
# 1. Send a terminal event first (out of order)
curl -s -X POST http://localhost:8000/webhooks/call-status \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "evt_002",
    "call_id": "call_xyz",
    "status": "completed",
    "timestamp": "2024-01-15T10:30:00Z",
    "metadata": {"duration_sec": 42}
  }' | python3 -m json.tool

# 2. Send an earlier lifecycle event late -> recorded in audit log, ignored for current state
curl -s -X POST http://localhost:8000/webhooks/call-status \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "evt_001",
    "call_id": "call_xyz",
    "status": "in-progress",
    "timestamp": "2024-01-15T10:29:15Z",
    "metadata": {}
  }' | python3 -m json.tool

# 3. Query current state -> stays "completed"
curl -s http://localhost:8000/calls/call_xyz | python3 -m json.tool
```

### Running Tests

Tests run against a real PostgreSQL database (no SQLite mocks) to verify `ON CONFLICT` semantics and concurrent row-level locking:

```bash
# With Docker Compose running:
docker compose exec api pytest -v

# Or locally against a running Postgres instance:
createdb bolna_test
pytest -v
```

## API Endpoints

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `POST` | `/webhooks/call-status` | Ingest a call status webhook (`200 OK` for `applied`, `duplicate`, or `ignored_stale`). |
| `GET` | `/calls/{call_id}` | Return the current materialized state of a call (`404` if unknown). |
| `GET` | `/calls/{call_id}/events` | Return all deduplicated events recorded for a call in chronological order (`404` if unknown). |
| `GET` | `/health` | Verify API and PostgreSQL connectivity. |

## Key Design Decisions

### Data Model

Two tables keep reads fast without losing auditability:

- **`call_events`**: Append-only event ledger keyed by `event_id` (`PRIMARY KEY`), storing every unique webhook payload (`call_id`, `status`, `status_rank`, `event_timestamp`, `metadata`, `received_at`).
- **`calls`**: Materialized current state keyed by `call_id` (`PRIMARY KEY`) for O(1) lookups via `GET /calls/{call_id}`.

### How Duplicates Are Handled

Every webhook is first inserted into `call_events` using:

```sql
INSERT INTO call_events (...) VALUES (...)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id;
```

- If no row is returned, the event was already processed. The service does not mutate `calls` and returns `200 OK` with `outcome: "duplicate"` and `applied: false` so telephony providers stop retrying.
- Under PostgreSQL `READ COMMITTED`, if two identical webhooks arrive concurrently, the second transaction blocks on the unique index tuple until the first commits, then observes the conflict and reads the committed `calls` state.

### How Out-of-Order Events Are Handled

After the idempotent ledger insert succeeds, the service updates `calls` in a single atomic statement:

```sql
INSERT INTO calls (...) VALUES (...)
ON CONFLICT (call_id) DO UPDATE SET ...
WHERE
  EXCLUDED.status_rank > calls.status_rank
  OR (EXCLUDED.status_rank = calls.status_rank AND EXCLUDED.last_event_timestamp > calls.last_event_timestamp)
  OR (EXCLUDED.status_rank = calls.status_rank AND EXCLUDED.last_event_timestamp = calls.last_event_timestamp AND EXCLUDED.last_event_id > calls.last_event_id)
RETURNING call_id;
```

Status progression is ranked explicitly:

`initiated (1) < ringing (2) < in-progress (3) < completed (4) = failed (4)`

Why this precedence rule:
- **Lifecycle rank beats timestamp**: A late `in-progress` event can never regress a `completed` or `failed` call, even if provider edge clocks are slightly skewed.
- **Timestamp breaks same-rank ties**: If two events share a rank (e.g., `completed` vs `failed` or an updated terminal payload), the later `timestamp` wins.
- **Deterministic `event_id` tie-breaker**: `(status_rank, event_timestamp, event_id)` is a strict total order, so any arrival permutation converges to the exact same state.
- **Concurrency safety**: PostgreSQL locks the conflicting `call_id` row during `ON CONFLICT DO UPDATE`, preventing lost updates without application-level locks.
- Late events are still stored in `call_events` and return `200 OK` with `outcome: "ignored_stale"` for observability.

## What I'd Do Differently With More Time

If taking this to production, the first thing I'd add is **provider webhook signature verification (HMAC + replay window) and versioned Alembic migrations** (replacing `create_all` on startup).

### Other Known Gaps

- **Conflicting payload on reused `event_id`**: Currently `event_id` is treated as an immutable provider idempotency key. Storing a canonical payload hash on `call_events` would let the service detect and alert (or return `409 Conflict`) if a provider ever reuses an `event_id` with different fields.
- **Metadata merging**: `calls.metadata` reflects the winning event's `metadata` rather than merging keys across earlier stages (all per-event metadata remains available in `call_events`).
- **Burst absorption**: Synchronous DB writes in the request handler are simple and reliable at low-to-moderate volume; at high telephony burst rates, buffering raw webhooks into a durable queue (or partitioned Postgres inbox with `SKIP LOCKED` workers) would decouple webhook acknowledgment latency from database load.
- **Retention & partitioning**: `call_events` grows monotonically; in production it should be range-partitioned by `received_at` with an archival policy.
