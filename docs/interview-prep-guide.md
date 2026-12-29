# WebhookForge — Architecture, Decisions & Interview Prep Guide

> **Synced to `main` (`55c6812`)** | **Verified:** `ruff`, `mypy` (32 files), **104 passing tests** (`91%` coverage) in Docker (Python 3.12)

---

## 1. What WebhookForge Is (30-Second Pitch)

WebhookForge is a **reliable webhook delivery engine** built with **FastAPI, Celery 5, PostgreSQL 15, and Redis**. When an event happens, it atomically deduplicates the event, stores a transactional outbox record, fans it out to matching active subscriptions, and delivers HMAC-SHA256–signed HTTP POST requests with **at-least-once guarantees**, exponential backoff with jitter, a PostgreSQL dead-letter queue (DLQ), and race-safe manual replay.

---

## 2. Architecture & End-to-End Flow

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
                                  (if broker fails/times out → Celery Beat sweeper recovers)
                                                          ▼
                                                 Redis Broker (DB 1)
                                                          │
                                                          ▼
                                         Celery Worker: dispatch_event
                                           - FOR UPDATE on outbox_records
                                           - Enqueues deliver_webhook per active sub
                                           - Marks dispatched_at, clears next_attempt_at
                                                          ▼
                                         Celery Worker: deliver_webhook
                                           - Loads event + active sub (skips if inactive/missing)
                                           - HMAC-SHA256 signs payload (t={ts},sha256={hex})
                                           - SSRF egress check (is_global, not multicast, no NAT64)
                                           - Re-checks subscription.active right before POST
                                           - httpx.Client(follow_redirects=False, timeout=5s)
                                           - Upserts delivery_attempts (ON CONFLICT DO UPDATE)
                                           - Publishes status update to Redis Pub/Sub (DB 0)
                                           - On failure: retry w/ backoff+jitter (5 total attempts)
                                           - On exhaustion or policy block: upsert dlq_records
```

### Tech Stack (Why Each Piece?)
- **FastAPI + `asyncpg`:** Async-native REST layer; keeps I/O non-blocking.
- **Celery 5 + `psycopg2`:** Mature Python task queue for retries, backoff, late acks (`task_acks_late=True`, `task_reject_on_worker_lost=True`), and scheduled Beat tasks.
- **PostgreSQL 15:** System of record for idempotency (`ON CONFLICT`), transactional outbox, delivery attempt history, and DLQ (survives Redis resets).
- **Redis 7:** Separated logically by DB — app/Pub/Sub (`DB 0`), Celery broker (`DB 1`), result backend (`DB 2`).
- **Alembic:** Versioned schema migrations (`20261013_0001` → `20261223_0002` → `20261226_0003`).
- **`httpx` + `structlog`:** Explicit `follow_redirects=False` and JSON structured logging.

---

## 3. What Is Built Right Now

| Endpoint / Component | Key Behavior |
|---|---|
| `POST /subscriptions` | Auth (`X-API-Key`), HTTPS + event-type regex + non-blank secret validation, SSRF egress check (`asyncio.to_thread`), returns `201` (never echoes `secret`). |
| `GET /subscriptions` | Lists active subscriptions; optional `?event_type=` filter backed by PostgreSQL GIN index on `TEXT[]`. |
| `DELETE /subscriptions/{id}` | Soft-deactivates (`active = False`) to preserve delivery history. |
| `POST /events` | Auth + required `Idempotency-Key` (`400` if missing). Atomic `ON CONFLICT DO NOTHING` (`202` new / `200` duplicate). Writes `outbox_records` in the same commit. Offloads `dispatch_event.delay()` with `to_thread` + `2s` timeout; falls back to sweeper on broker failure. |
| `GET /events/{id}/deliveries` | Auth. Paginated by distinct `subscription_id` (`limit` `1–200`, optional `subscription_id` filter), ordered chronologically by `MIN(attempted_at)`. Returns `total_subscriptions`, `limit`, `offset`. Never leaks `secret`. |
| `POST /events/{id}/replay` | Auth. Locks `dlq_records` with `FOR UPDATE`; `404` if missing, `409` if already replayed or inactive subscription. Passes `attempt_offset = MAX(attempt_number)` so replays record attempts `6+`. Distinguishes `TimeoutError` (keeps `replayed_at`, returns `503`) from definite broker errors (reverts `replayed_at`, returns `503`). |
| `GET /health/live` | Zero external calls; returns `200 {"status": "alive"}` (safe liveness probe). |
| `GET /health` | Checks Postgres, Redis (`DB 0`), Celery broker (`DB 1` separately), and cached Celery worker count (`5s` `time.monotonic()` TTL). Returns `503` if Postgres/Redis/broker fails; `200 degraded` if only `celery_workers == 0`. |
| `sweep_undispatched_outbox` | Celery Beat every 30s. Claims rows with `FOR UPDATE SKIP LOCKED`, `next_attempt_at` lease (`60s`), `dispatch_attempts < 5` cap, `next_attempt_at ASC NULLS FIRST` fair ordering. |

### Database Tables & Key Constraints
1. **`subscriptions`:** GIN index on `event_types`; soft-deleted via `active`.
2. **`events`:** `UNIQUE` index on `idempotency_key` (atomic deduplication anchor).
3. **`outbox_records`:** `UNIQUE (event_id)`, `next_attempt_at` lease column, `dispatch_attempts`, `last_error`, `dispatched_at`.
4. **`delivery_attempts`:** `UNIQUE (event_id, subscription_id, attempt_number)` (idempotent upserts under `task_acks_late`), `CHECK` on `status`, `ON DELETE RESTRICT` on `subscription_id` (protects audit history).
5. **`dlq_records`:** `UNIQUE (event_id, subscription_id)`, `final_attempt_id`, `reason`, `created_at`, `replayed_at`.

### Still Remaining (Be Honest in Interviews!)
- `GET /metrics` (Prometheus counters/histogram/DLQ gauge + multiprocess wiring)
- `GET /ws` (WebSocket live updates consuming Redis `delivery_updates`)
- Rate limiting on `POST /events` (`RATE_LIMIT_EVENTS_PER_MINUTE`)
- `scripts/seed.py`, CI workflow (`.github/workflows/ci.yml`), `k6` load test & worker-kill failure-injection logs

---

## 4. Break-and-Fix Highlights (Your Strongest Stories)

| Story | What Broke | Fix | Doc |
|---|---|---|---|
| **A — SSRF & DNS** | `100.64.0.1` & `100.100.100.200` bypassed the IP denylist; multicast `224.0.0.1` reported `is_global=True` on Python 3.12; transient DNS blips dead-lettered on attempt 1. | Allowlist (`is_global and not is_multicast`), unwrapped `ipv4_mapped`, blocked NAT64 + URL creds, `follow_redirects=False`, split sibling `EgressResolutionError` for retries. | [ssrf-egress-hardening.md](security/ssrf-egress-hardening.md) |
| **B — Outbox Sweeper** | Repeated Beat re-enqueues during worker lag; poison-pill rows starved newer events; sync `.delay()` froze FastAPI's event loop; module-level `now` froze timestamps. | `next_attempt_at` lease + `FOR UPDATE SKIP LOCKED`, `max_attempts=5`, `NULLS FIRST`, `now` per call, `to_thread` + `2s` timeout. | [outbox-sweeper-hardening.md](reliability/outbox-sweeper-hardening.md) |
| **C — Health Checks** | Returned `200` when DB/Redis died; uncached `celery inspect` DoS'd the broker; ignored `CELERY_BROKER_URL`. | `503` on core failure, `5s` monotonic TTL cache (caching `0` on failure), separate broker probe, `/health/live`. | [health-check-hardening.md](reliability/health-check-hardening.md) |
| **D — Delivery Skips** | Silent skips left zero Pub/Sub trace; deactivation race between DB read and HTTP POST. | Emit `"skipped"` to Pub/Sub; re-check `is_subscription_active()` right before `httpx.Client.post()`. | [delivery-skip-hardening.md](reliability/delivery-skip-hardening.md) |
| **E — Operator APIs** | Unbounded `/deliveries` fan-out; `ON DELETE CASCADE` wiped history; replay overwrote attempts `1–5`; failed replay left stale DLQ; timeout rollback risked duplicate replay. | Subscription-level pagination, `ON DELETE RESTRICT`, `attempt_offset`, `ON CONFLICT DO UPDATE` in `move_to_dlq`, keep `replayed_at` on `TimeoutError`. | [mvp-endpoints.md](api/mvp-endpoints.md) |

---

## 5. Most Frequently Asked Interview Questions

### General Project Questions

**Q1. What problem does WebhookForge solve?**  
Delivering webhooks reliably when subscribers go down, time out, or clients retry requests. It solves duplicate ingestion, silent task loss on worker crash, thundering-herd retries, permanent failures (DLQ + manual replay), and SSRF against internal networks.

**Q2. Can you guarantee *exactly-once* webhook delivery?**  
No — over a network, a worker can send an HTTP POST and crash before recording the response (the two-generals problem). WebhookForge guarantees **atomic idempotent ingestion** and **at-least-once delivery**, plus sends a unique `X-Webhook-Delivery` header so subscribers can deduplicate on their side.

**Q3. Walk me through what happens on a `POST /events` request.**  
Auth checks `X-API-Key` (`secrets.compare_digest`), validates the `Idempotency-Key` header and payload size (≤64KB), then runs an atomic Postgres transaction: `INSERT INTO events ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id` and inserts an `outbox_records` row. Duplicates return `200`. New events offload `dispatch_event.delay()` via `asyncio.to_thread` with a 2s timeout and return `202`—if Redis fails, the Beat sweeper recovers the committed outbox row.

**Q4. What was the hardest bug or most interesting trade-off you hit?**  
Two great choices: (1) Finding that `100.64.0.1` bypassed our 6-flag IP denylist and `224.0.0.1` reported `is_global=True` on Python 3.12—forcing a switch to a fail-closed allowlist and sibling `EgressResolutionError` for transient DNS retries. (2) Handling `TimeoutError` on replay enqueue: Python's `asyncio.wait_for` can't cancel a running worker thread, so reverting `replayed_at` on timeout risks duplicate replays—we keep it set and return `503` ("outcome unknown") instead.

### System Design & Reliability Questions

**Q5. Why use PostgreSQL `ON CONFLICT` instead of `SELECT` then `INSERT`?**  
`SELECT` then `INSERT` has a TOCTOU race condition: two concurrent requests both see `None` and both insert. `INSERT ... ON CONFLICT DO NOTHING RETURNING id` pushes deduplication to the database's unique index atomically—safe across any number of API replicas.

**Q6. Why a transactional outbox instead of just calling Celery `.delay()` after `commit()`?**  
Postgres and Redis don't share a transaction. If the API crashes or Redis drops between `commit()` and `.delay()`, the event is permanently stranded. Writing `outbox_records` inside the same Postgres transaction guarantees the intent to dispatch is never lost; a leased Celery Beat sweeper recovers any row still marked `dispatched_at IS NULL`.

**Q7. Why `task_acks_late=True` and `task_reject_on_worker_lost=True`?**  
By default Celery ACKs a task before running it, so a `SIGKILL`/OOM crash silently loses the webhook. Late ACKs + `reject_on_worker_lost` re-queue unfinished tasks automatically. The trade-off is possible re-execution, which we absorb using `UNIQUE (event_id, subscription_id, attempt_number)` + `ON CONFLICT DO UPDATE` in `record_attempt`.

**Q8. Why exponential backoff *with jitter*?**  
Without jitter, 100 failed deliveries against a restarting subscriber retry at the exact same second (thundering herd), knocking it down again. Adding 0–10% positive jitter across `5s, 10s, 20s, 40s` (5 total attempts) spreads recovery traffic smoothly.

**Q9. Why store the DLQ in PostgreSQL instead of a Redis list?**  
A DLQ is operator-facing audit data. Storing it in PostgreSQL makes it queryable alongside `events`, `subscriptions`, and `delivery_attempts`, enforces `UNIQUE (event_id, subscription_id)`, tracks `replayed_at`, and survives Redis restarts/flushes.

**Q10. How do you handle poison pills in the outbox sweeper?**  
Three layers: (1) `next_attempt_at` lease with `FOR UPDATE SKIP LOCKED` prevents duplicate re-enqueues across slow workers or multiple Beat instances; (2) `dispatch_attempts < max_attempts` (incremented on claim, not just success) stops permanently failing rows from starving newer events; (3) `ORDER BY next_attempt_at ASC NULLS FIRST, created_at` lets fresh rows go first.

### Security & API Questions

**Q11. How do you sign webhooks and prevent replay attacks?**  
Every outgoing POST includes `X-Webhook-Signature: t={unix_ts},sha256={hex}` computed with HMAC-SHA256 over `f"{timestamp}.".encode() + payload`. Subscribers verify using `hmac.compare_digest` (constant-time) and reject timestamps outside a tolerance window (default 300s).

**Q12. What SSRF risk still remains in WebhookForge, and how would you fix it?**  
DNS rebinding (TOCTOU): `validate_egress_url` resolves DNS and discards the IP; `httpx.Client.post` resolves DNS a second time. To eliminate it completely, return the validated IP, connect to it directly, preserve the original `Host` header, and pass `sni_hostname` for TLS verification.

**Q13. Why does replay use `attempt_offset` instead of resetting to attempt 1?**  
Because `delivery_attempts` has `UNIQUE (event_id, subscription_id, attempt_number)` and upserts on conflict. Starting a replay at attempt `1` would overwrite the original dead-lettered attempts `1–5`. Passing `attempt_offset = MAX(attempt_number)` preserves history cleanly as attempts `6–10`.

**Q14. Why paginate `GET /events/{id}/deliveries` by `subscription_id` instead of attempt rows?**  
Paginating raw attempt rows splits one subscription's retry history across two pages. Paginating distinct `subscription_id`s keeps each subscription's timeline intact while capping payload size.

**Q15. How would you scale WebhookForge to 10× traffic?**  
- Add a partial index on `outbox_records (next_attempt_at, created_at) WHERE dispatched_at IS NULL`.
- Pool/reuse `httpx.Client` connections in workers and split Celery queues (fast first-attempt queue vs. slow retry queue).
- Rate-limit per API key *and* per subscriber endpoint.
- Add circuit breakers for persistently failing subscriber domains.
- Move replay enqueueing onto the shared transactional outbox for 100% atomicity.
