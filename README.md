# WebhookForge

Reliable webhook delivery engine built with **FastAPI**, **Celery 5**, **PostgreSQL 15**, and **Redis**. It atomically ingests and deduplicates events, fans them out to registered subscriber endpoints, and delivers HMAC-SHA256–signed HTTP POST requests with **at-least-once guarantees**, exponential backoff with jitter, a PostgreSQL dead-letter queue (DLQ), and race-safe manual replay.

---

## Delivery Guarantee

WebhookForge guarantees **atomic idempotent event ingestion** and **at-least-once delivery processing**. It prevents duplicate event creation and duplicate delivery-attempt rows, while acknowledging that exactly-once delivery across a network is impossible (a worker may send a webhook and crash before recording the response). Every outgoing request therefore includes a unique `X-Webhook-Delivery` ID for subscriber-side deduplication.

---

## Architecture

```text
Client ──POST /events (X-API-Key, Idempotency-Key)──► FastAPI (asyncpg)
                                                          │
                         ┌────────────────────────────────┴────────────────────────┐
                         │ Single Postgres transaction                             │
                         │  1. INSERT events ON CONFLICT DO NOTHING RETURNING id   │
                         │  2. INSERT outbox_records (topic='event.received')      │
                         └────────────────────────────────┬────────────────────────┘
                                                          │
                              await asyncio.wait_for(to_thread(dispatch_event.delay), 2s)
                                (on broker failure/timeout → Beat sweeper recovers)
                                                          ▼
                                                 Redis Broker (DB 1)
                                                          │
                                                          ▼
                                         Celery Worker: dispatch_event
                                           - SELECT ... FOR UPDATE on outbox_records
                                           - Enqueues deliver_webhook per active sub
                                           - Marks dispatched_at, clears next_attempt_at
                                                          ▼
                                         Celery Worker: deliver_webhook
                                           - Checks target exists & subscription active
                                           - Signs payload (HMAC-SHA256 + timestamp)
                                           - SSRF egress check (is_global, not multicast)
                                           - Re-checks subscription.active before POST
                                           - httpx.Client(follow_redirects=False, timeout=5s)
                                           - Upserts delivery_attempts (ON CONFLICT UPDATE)
                                           - Publishes status to Redis Pub/Sub (DB 0)
                                           - Retries w/ backoff+jitter (5 total attempts)
                                           - Dead-letters to dlq_records on exhaustion
```

**Background recovery:** `celery_beat` runs `sweep_undispatched_outbox` every 30s using `next_attempt_at` leases (`FOR UPDATE SKIP LOCKED`), a 5-attempt cap, and `NULLS FIRST` fair ordering.

---

## Engineering Highlights

- **Atomic Idempotency:** `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id` prevents duplicate events under concurrent retries (`202` new, `200` duplicate).
- **Transactional Outbox & Poison-Pill Protection:** Event rows and outbox rows commit together. `POST /events` offloads sync Celery `.delay()` calls with `asyncio.to_thread` + a 2s timeout so Redis stalls never freeze FastAPI's event loop. Stale rows are reclaimed safely via leased `SKIP LOCKED` sweeps with a 5-attempt cap.
- **Crash-Safe Workers (`task_acks_late=True`):** Combined with `task_reject_on_worker_lost=True` and a `UNIQUE (event_id, subscription_id, attempt_number)` upsert ledger so re-delivered tasks never crash or create duplicate attempt rows.
- **Retry Policy & DLQ:** 5 total attempts (initial + 4 retries) with exponential backoff + jitter (`5s, 10s, 20s, 40s`). Exhausted deliveries move to PostgreSQL `dlq_records` (updated in place via `ON CONFLICT DO UPDATE` if a manual replay fails again).
- **SSRF & Egress Hardening:** Allowlist validation (`ip.is_global and not ip.is_multicast`), IPv4-mapped IPv6 unwrapping, NAT64 prefix blocking (`64:ff9b::/96`, `64:ff9b:1::/48`), URL credential rejection, explicit `follow_redirects=False`, and sibling `EgressResolutionError` so transient DNS blips retry instead of dead-lettering immediately.
- **Hardened Health Checks:** `GET /health/live` (zero external calls) separated from `GET /health` readiness (`503` on Postgres, Redis, or Celery broker failure; `5s` `time.monotonic()` TTL cache on Celery worker inspection).
- **Audit-Safe Operator APIs:** `GET /events/{id}/deliveries` paginates by distinct `subscription_id` in chronological order; `delivery_attempts.subscription_id` uses `ON DELETE RESTRICT` so hard-deletes cannot wipe history. `POST /events/{id}/replay` locks `dlq_records` with `FOR UPDATE`, preserves prior attempts via `attempt_offset`, and keeps `replayed_at` set on enqueue `TimeoutError` to prevent blind double-replays.

---

## Implemented API Endpoints

Write and operator endpoints require the `X-API-Key` header (verified with constant-time `secrets.compare_digest`).

| Method & Path | Auth | Purpose |
| --- | :---: | --- |
| `POST /subscriptions` | `X-API-Key` | Register an HTTPS webhook subscription (SSRF-validated; never echoes `secret`). |
| `GET /subscriptions` | — | List active subscriptions (optional `?event_type=` filter, GIN-indexed). |
| `DELETE /subscriptions/{id}` | `X-API-Key` | Soft-deactivate a subscription (`active = false`) to preserve history. |
| `POST /events` | `X-API-Key` | Ingest an event (requires `Idempotency-Key` header; `202` queued / `200` duplicate). |
| `GET /events/{event_id}/deliveries` | `X-API-Key` | Paginated delivery attempt history grouped by subscription (`limit`, `offset`, `subscription_id`). |
| `POST /events/{event_id}/replay` | `X-API-Key` | Manually replay a dead-lettered `(event_id, subscription_id)` pair (`202` / `404` / `409` / `503`). |
| `GET /health/live` | — | Liveness probe (`200 {"status": "alive"}`, zero external calls). |
| `GET /health` | — | Readiness probe checking Postgres, Redis, Celery broker, and cached worker count (`503` on core failure). |

### Planned Next
- `GET /metrics` (Prometheus counters, delivery latency histogram, DLQ backlog gauge + multiprocess mode)
- `GET /ws` (WebSocket live updates consuming Redis `delivery_updates`)
- Rate limiting on `POST /events` (`RATE_LIMIT_EVENTS_PER_MINUTE`)
- `scripts/seed.py`, GitHub Actions CI workflow, `k6` load test, and worker-kill failure-injection log

---

## Webhook Signing & Verification

Outgoing requests include:
- `Content-Type: application/json`
- `X-Webhook-Event: <event_type>`
- `X-Webhook-Delivery: <uuid>`
- `X-Webhook-Signature: t=<unix_timestamp>,sha256=<hex_digest>`

Reference verification helper (matches [app/services/signing.py](app/services/signing.py)):

```python
import hashlib, hmac, time

def verify_signature(payload: bytes, header: str, secret: str, tolerance_seconds: int = 300) -> bool:
    try:
        parts = dict(item.split("=", 1) for item in header.split(","))
        timestamp = int(parts["t"])
        received_sig = parts["sha256"]
    except (KeyError, ValueError):
        return False

    if abs(time.time() - timestamp) > tolerance_seconds:
        return False

    expected = hmac.new(
        secret.encode("utf-8"),
        f"{timestamp}.".encode() + payload,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(expected, received_sig)
```

---

## Quickstart

### Prerequisites
- Docker & Docker Compose

### Windows (PowerShell)
```powershell
# 1. Configure environment
Copy-Item .env.example .env

# 2. Start API, Celery worker, Celery Beat, PostgreSQL, Redis, and Prometheus
.\scripts\dev.ps1

# 3. Apply database migrations (new terminal)
.\scripts\migrate.ps1

# 4. Run linter, type checker, and test suite
.\scripts\lint.ps1
.\scripts\test.ps1
```

### Linux / macOS
```bash
cp .env.example .env
make dev       # start all services
make migrate   # apply Alembic migrations
make lint      # ruff + mypy
make test      # pytest with coverage
```

### Services

| Service | Address |
| --- | --- |
| FastAPI API | <http://localhost:8000> (docs at `/docs`) |
| Prometheus | <http://localhost:9090> |
| PostgreSQL | `localhost:5432` |
| Redis | `localhost:6379` (DB 0: app/Pub/Sub, DB 1: broker, DB 2: results) |

---

## Key Environment Variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `POSTGRES_URL` | `postgresql+asyncpg://...` | Async Postgres DSN (sync URL derived automatically for Celery/Alembic) |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis URL for Pub/Sub and app state |
| `CELERY_BROKER_URL` | falls back to `REDIS_URL` | Celery task broker |
| `CELERY_RESULT_BACKEND` | falls back to `REDIS_URL` | Celery result backend |
| `API_KEY` | `dev-api-key` | Required `X-API-Key` value for protected endpoints |
| `MAX_DELIVERY_RETRIES` | `4` | Retries after initial attempt (`5` total attempts) |
| `DELIVERY_TIMEOUT_SECONDS` | `5.0` | Per-attempt HTTP POST timeout |
| `MAX_PAYLOAD_SIZE_BYTES` | `65536` | Max event JSON payload size (64 KB) |
| `ALLOW_PRIVATE_EGRESS` | `False` | Local/test-only bypass for egress IP validation |
| `RATE_LIMIT_EVENTS_PER_MINUTE` | `100` | Configured rate limit (enforcement planned) |

---

## Verification Status

Latest verified run on `main` (Docker, Python 3.12):
- `ruff check app/ tests/` — **passed**
- `mypy app/` — **0 issues in 32 source files**
- `pytest tests/ -v --cov=app` — **104 passed** (`91%` coverage)

---

## Documentation

- [Interview Prep & Architecture Guide](docs/interview-prep-guide.md) — end-to-end flow, schema, and 15 FAQs
- [Architecture Decision Records](docs/adr) — idempotency, `acks_late`, Postgres DLQ, backoff/jitter, outbox & egress safety, `Idempotency-Key` header
- [SSRF & Egress Hardening](docs/security/ssrf-egress-hardening.md) — break-and-fix notes
- [Outbox Sweeper Hardening](docs/reliability/outbox-sweeper-hardening.md) — leases, `SKIP LOCKED`, poison pills, non-blocking dispatch
- [Health Check Hardening](docs/reliability/health-check-hardening.md) — readiness/liveness, worker cache, broker probe
- [Delivery Skip Hardening](docs/reliability/delivery-skip-hardening.md) — skip visibility & deactivation race guard
- [MVP Endpoints Notes](docs/api/mvp-endpoints.md) — `GET /deliveries` and `POST /replay` design & break-and-fix notes
