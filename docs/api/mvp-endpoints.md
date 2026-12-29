# MVP Endpoints — Design, Break & Fix Notes

Living reference for WebhookForge's operator, observability, and rate-limiting endpoints.

---

## 1. `GET /events/{event_id}/deliveries`

**Files:** [app/schemas/delivery.py](../../app/schemas/delivery.py), [app/services/events.py](../../app/services/events.py), [app/api/events.py](../../app/api/events.py), [app/models/delivery_attempt.py](../../app/models/delivery_attempt.py), [alembic/versions/20261226_0003_restrict_subscription_delete_on_delivery_attempts.py](../../alembic/versions/20261226_0003_restrict_subscription_delete_on_delivery_attempts.py)  
**Verified with:** `alembic upgrade head` (`20261226_0003`), `ruff check`, `mypy app/` (32 files), `pytest --cov=app` (`95 passed`, `93%` coverage)

### Design
- **Auth:** Requires `X-API-Key` (responses include `endpoint_url`, `response_body`, and `error_detail`).
- **Response:** Groups attempts by subscription with debugging fields (`attempt_number`, `status`, `response_code`, `response_body`, `error_detail`, `attempted_at`, `completed_at`). Never selects or returns `subscriptions.secret`.
- **Pagination unit:** Paginates by **subscription** (`limit` `1–200`, default `50`; `offset >= 0`; optional `subscription_id` filter) so a subscription's retry history is never split across pages.

### Break & Fix Table

| # | Bug / Failure Mode | Root Cause | Fix | Verified By |
|---|---|---|---|---|
| 1 | **Unbounded fan-out (memory spike)** | Single query loaded every attempt for an event into RAM (e.g., 10k subs × 5 attempts × 1KB ≈ 50MB+). | Two-step query: paginate distinct `subscription_id`s first, return `total_subscriptions`/`limit`/`offset`, then `JOIN` only `subscription_id IN (page_sub_ids)`. | `test_get_deliveries_groups_by_subscription_and_orders_attempts`, `test_get_deliveries_rejects_limit_above_max` |
| 2 | **Hard-delete erased audit history** | `delivery_attempts.subscription_id` used `ON DELETE CASCADE`, making deleted subscriptions vanish as `"deliveries": []`. | Switched FK to `ON DELETE RESTRICT` via migration `20261226_0003` (matching `dlq_records` and soft-delete design). | `test_subscription_hard_delete_restricted_when_attempts_exist` |
| 3 | **Non-chronological ordering** | Ordered by random UUID (`subscription_id`). | `GROUP BY subscription_id ORDER BY MIN(attempted_at), subscription_id` and preserved page order when building the response. | `test_get_deliveries_orders_subscriptions_chronologically` |
| 4 | **`TestClient` + `asyncpg` event-loop crash** | Sync `TestClient` creates/closes a new loop per request while `asyncpg` pooled connections stay bound to the first loop (`RuntimeError: Event loop is closed`). | Used `httpx.AsyncClient(transport=httpx.ASGITransport(app=app))` in async integration tests sharing pytest's session loop. | All tests in `test_event_deliveries.py` |
| 5 | **`ruff B008` on `Query(default=None)`** | Function call in default argument value. | Used `Annotated[uuid.UUID | None, Query()] = None`. | `ruff check` |

### Interview Q&A
**Q: Why paginate by `subscription_id` instead of `delivery_attempts.id`?**  
Paginating raw attempt rows can split a single subscription's retry timeline across two pages. Paginating distinct `subscription_id`s guarantees every returned subscription includes its complete attempt history, while capping payload size.

**Q: Why `ON DELETE RESTRICT` instead of `CASCADE` on `delivery_attempts.subscription_id`?**  
WebhookForge soft-deletes subscriptions (`active = False`) specifically to preserve delivery audit history. `RESTRICT` enforces that invariant at the database level so an accidental hard-delete can't silently wipe historical records.

---

## 2. `POST /events/{event_id}/replay`

**Files:** [app/schemas/delivery.py](../../app/schemas/delivery.py), [app/services/events.py](../../app/services/events.py), [app/services/delivery.py](../../app/services/delivery.py), [app/tasks/deliver.py](../../app/tasks/deliver.py), [app/api/events.py](../../app/api/events.py), [tests/integration/test_event_replay.py](../../tests/integration/test_event_replay.py)  
**Verified with:** `ruff check`, `mypy app/` (32 files), `pytest --cov=app` (`104 passed`, `91%` coverage) on Python 3.12 (Docker)

### Design
- **Auth:** Requires `X-API-Key`.
- **Idempotent / race-safe claim:** Locks `dlq_records` row with `SELECT ... FOR UPDATE`; rejects already-replayed rows and inactive subscriptions with `409 Conflict`.
- **Preserves attempt history:** Computes `attempt_offset = COALESCE(MAX(attempt_number), 0)` and passes it to `deliver_webhook` so replays record attempts `6+` instead of overwriting `1–5`.
- **Non-blocking enqueue:** Offloads `deliver_webhook.delay(...)` with `asyncio.wait_for(asyncio.to_thread(...), timeout=2.0)`.

### Break & Fix Table

| # | Bug / Failure Mode | Root Cause | Fix | Verified By |
|---|---|---|---|---|
| 1 | **Stale DLQ record on failed replay** | `move_to_dlq` used `ON CONFLICT DO NOTHING`, leaving `reason` and `final_attempt_id` frozen at attempt #5 after attempts `6–10` failed. | Switched to `ON CONFLICT DO UPDATE` updating `reason` and `final_attempt_id` while preserving original `created_at`. | Live repro (`HTTP 500: boom` on attempt #10), `test_move_to_dlq_is_idempotent` |
| 2 | **Phantom enqueue on `wait_for` timeout** | `asyncio.wait_for` can't cancel a running Python thread; reverting `replayed_at = None` on timeout allowed a blind retry to double-enqueue. | Added explicit `except TimeoutError` branch that logs `replay_enqueue_timeout`, **keeps** `replayed_at` set, and returns `503` ("outcome unknown"). Kept rollback only for definite broker errors (`ConnectionError`, etc.). | `test_replay_keeps_replayed_at_and_returns_503_on_timeout`, `test_replay_reverts_replayed_at_and_returns_503_on_broker_failure` |
| 3 | **Concurrent double-replay** | Needed proof that two simultaneous clicks can't both enqueue. | `SELECT ... FOR UPDATE` on `dlq_records` serializes concurrent callers. | `test_replay_concurrent_requests_allow_only_one` (`[202, 409]`, 1 enqueue) |

### Known Follow-Ups
- Move replay enqueueing onto the transactional outbox (same pattern as `POST /events`) for 100% Postgres/broker atomicity.
- Add full replay audit history (`replay_count` / separate replay log table) if multi-replay is ever needed.

### Interview Q&A
**Q: Why add `attempt_offset` instead of letting replay start at attempt 1?**  
`delivery_attempts` has `UNIQUE (event_id, subscription_id, attempt_number)` and uses `ON CONFLICT DO UPDATE` for `task_acks_late` idempotency. Starting a replay at attempt 1 would overwrite the original dead-lettered attempts `1–5` and destroy the audit trail.

**Q: Why handle `TimeoutError` differently from `ConnectionError` when reverting `replayed_at`?**  
`ConnectionError` means the broker call definitely failed, so reverting `replayed_at` lets the operator safely retry. `TimeoutError` in `asyncio.wait_for(asyncio.to_thread(...))` only cancels the wait—the worker thread may still publish to Redis seconds later. Keeping `replayed_at` set prevents a blind retry from triggering duplicate replays.
