# Outbox Sweeper & Dispatch Hardening — Break & Fix Notes

**Area:** [app/models/outbox.py](../../app/models/outbox.py), [app/tasks/dispatch.py](../../app/tasks/dispatch.py), [app/api/events.py](../../app/api/events.py), [alembic/versions/20261223_0002_add_outbox_next_attempt_at.py](../../alembic/versions/20261223_0002_add_outbox_next_attempt_at.py)  
**Verified with:** `alembic upgrade head` (`20261223_0002`), `ruff check`, `mypy app/` (31 files), `pytest --cov=app` (`83 passed`, `96%` coverage) on Python 3.12 (Docker)

---

## 1. What We Broke & Fixed

| # | Bug / Failure Mode | Root Cause | Fix | Verified By |
|---|---|---|---|---|
| **B1** | **Queue amplification / duplicate enqueue** | `sweep_undispatched_outbox` read `dispatched_at IS NULL` every 30s without claiming rows. Slow workers (>30s) or multiple Beat instances re-enqueued the same `event_id` repeatedly. | Added nullable `next_attempt_at` lease column (with Alembic migration), claimed rows with `FOR UPDATE SKIP LOCKED`, filtered `next_attempt_at IS NULL OR next_attempt_at <= now`, bumped `next_attempt_at = now + lease_seconds`, and enqueued outside the DB transaction. | `test_sweep_undispatched_outbox_twice` |
| **B1b** | **Frozen `now` timestamp** | `now = datetime.now(UTC)` was evaluated at module import time instead of per task call, preventing expired leases from ever being reclaimed. | Moved `now = datetime.now(UTC)` inside `sweep_undispatched_outbox` so `cutoff` and `lease_until` share a fresh timestamp per run. | `test_sweep_undispatched_outbox_twice` |
| **B2** | **Poison-pill starvation (head-of-line blocking)** | Sweeper ordered by `created_at LIMIT batch_size` with no cap on `dispatch_attempts` (and only incremented attempts on success inside `dispatch_event`). Failing old rows permanently blocked newer healthy events. | Added `max_attempts: int = 5` and `dispatch_attempts < max_attempts` filter, incremented `dispatch_attempts` on sweeper claim, and ordered fairly by `next_attempt_at.asc().nulls_first(), created_at`. | `test_sweep_undispatched_outbox_skips_poison_pills` |
| **B3** | **Sync `.delay()` blocking FastAPI event loop** | `create_event` (`async def`) called synchronous Kombu/Redis `dispatch_event.delay(...)` directly on the event loop; a slow/blackholed broker froze all concurrent requests on that worker. | Wrapped with `await asyncio.wait_for(asyncio.to_thread(dispatch_event.delay, str(result.event_id)), timeout=2.0)`. Timeouts fall into the existing `except` path, leaving the committed `OutboxRecord` for the sweeper. | `test_post_event_does_not_block_event_loop_on_slow_broker` |

---

## 2. Known Remaining Gaps (Good Follow-Up Talking Points)

- **No alerting/inspection for exhausted outbox rows:** Once a row reaches `dispatch_attempts == max_attempts`, the sweeper skips it silently. Production needs a Prometheus gauge/alert (or operator query) for `dispatched_at IS NULL AND dispatch_attempts >= max_attempts`.
- **Single-instance Beat monitoring:** If `celery_beat` crashes, `POST /events` still returns `202` on broker failure, so alerting on oldest undispatched outbox age is essential.
- **No partial index on undispatched rows yet:** At high scale, a partial index on `(next_attempt_at, created_at) WHERE dispatched_at IS NULL` keeps sweeper queries fast as `outbox_records` grows.

---

## 3. Interview-Ready Q&A

**Q: Why use a lease (`next_attempt_at`) with `FOR UPDATE SKIP LOCKED` in an outbox sweeper?**  
Without a lease, a slow worker or two concurrent Beat instances repeatedly re-enqueue the same undispatched rows (queue amplification). `FOR UPDATE SKIP LOCKED` lets multiple sweepers claim disjoint batches without blocking each other, and `next_attempt_at` suppresses duplicate re-enqueues until the lease expires.

**Q: Why call `dispatch_event.delay(...)` *outside* the database transaction?**  
Holding a PostgreSQL row lock during a network call to Redis ties up DB connections and slows concurrent writers if Redis stalls. Committing the lease claim first keeps locks short, and if Redis fails afterwards, the row is automatically reclaimed when the lease expires.

**Q: How do you prevent poison-pill events from starving healthy events in a batch sweeper?**  
Three things: (1) cap retries (`dispatch_attempts < max_attempts`), (2) increment `dispatch_attempts` on **claim**, not just on success, and (3) order by `next_attempt_at ASC NULLS FIRST, created_at` so fresh untouched rows always go ahead of retries.

**Q: Why wrap Celery's `.delay()` with `asyncio.to_thread` and `wait_for` in FastAPI?**  
Celery's `.delay()` uses synchronous socket I/O. Calling it directly in an `async def` handler freezes the single-threaded event loop during Redis stalls. Offloading it to a thread keeps other routes responsive, and a 2s `wait_for` timeout fails fast into the transactional outbox fallback.

**Q: In SQL, why did `next_attempt_at <= now` silently fail for new rows?**  
SQL uses three-valued logic: `NULL <= now()` evaluates to `UNKNOWN`, which `WHERE` filters out. Brand-new outbox rows start with `next_attempt_at = NULL`, so the predicate must explicitly include `OR next_attempt_at IS NULL`.
