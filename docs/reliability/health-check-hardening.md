# Health Check Hardening — Break & Fix Notes

**Area:** [app/api/health.py](../../app/api/health.py), [tests/unit/test_health_api.py](../../tests/unit/test_health_api.py)  
**Verified with:** `ruff check`, `mypy app/` (31 files), `pytest tests/unit/test_health_api.py -v` (`8 passed`) on Python 3.12 (Docker)

---

## 1. What We Broke & Fixed

| # | Bug / Failure Mode | Root Cause | Fix | Verified By |
|---|---|---|---|---|
| **C0** | **`/health` returned HTTP `200` when Postgres or Redis was down** | Status payload reported `"degraded"`, but FastAPI always sent `200 OK`, defeating Docker/load-balancer healthchecks. | Return `503 Service Unavailable` when core dependencies fail; keep `200` with `"status": "degraded"` when only `celery_workers == 0`. | `test_health_returns_503_when_postgres_fails`, `test_health_returns_503_when_redis_fails`, `test_health_returns_200_degraded_when_no_celery_workers` |
| **C1** | **Unauthenticated `celery inspect` DoS** | Every `GET /health` ran `celery_app.control.inspect(timeout=1.0).active()` in `asyncio.to_thread`, flooding Celery's broadcast control queue and tying up threadpool workers on spikes or downtime. | Cached worker count at module level with a `5.0s` `time.monotonic()` TTL in `_get_celery_worker_count()`, including on failure so a dead broker isn't hammered every request. | `test_health_caches_celery_worker_inspect`, `test_health_caches_zero_when_celery_inspect_fails` |
| **C2** | **Broker blind spot** | `/health` only pinged `REDIS_URL` (DB `0`), ignoring `CELERY_BROKER_URL` (DB `1` or a separate host). A dead broker looked like `redis: "connected"` + HTTP `200`. | Added `_check_broker()` with a 1s connect/read timeout (reusing `checks["redis"]` when URLs match) and included `"broker"` in `dependencies_healthy`. | `test_health_returns_503_when_broker_fails`, `test_health_returns_200_when_all_dependencies_healthy` |
| **C3** | **No liveness vs. readiness separation** | Single `/health` endpoint mixed process liveness with dependency readiness, risking restart loops when a dependency blinks. | Split out `GET /health/live` returning `200 {"status": "alive"}` with zero external calls; kept `GET /health` as the dependency readiness check. | `test_liveness_returns_200_without_checking_dependencies` |

---

## 2. Subtle Bugs Caught Along the Way

- **Missing `await`:** Calling `async def _get_celery_worker_count()` without `await` returned a coroutine object instead of an `int`.
- **Local vs. module-level cache:** Declaring cache variables inside the function reset them on every request.
- **`UnboundLocalError` on inspect failure:** Reading `active` after `try/except` crashed when `inspector.active()` raised before assigning `active`.

---

## 3. Known Remaining Gaps (Good Follow-Up Talking Points)

- **Process-local cache:** Each API replica maintains its own 5s worker-count cache (totally fine at small scale; at high replica counts, consider caching in Redis or exposing worker count via metrics).
- **Readiness policy trade-off:** `POST /events` can still durably commit to Postgres during a brief Redis/broker outage, so Kubernetes deployments should point **liveness** at `/health/live` and decide explicitly whether **readiness** should fail on broker errors.

---

## 4. Interview-Ready Q&A

**Q: Why separate `/health/live` from `/health` (readiness)?**  
Liveness asks *"is the process hung?"* and should never depend on external services—otherwise a Redis blip can trigger restart loops across every API replica. Readiness checks dependencies (`postgres`, `redis`, `broker`) so orchestrators know whether the service can handle full traffic.

**Q: Why use `time.monotonic()` instead of `time.time()` for a TTL cache?**  
Wall-clock time (`time.time()`) can jump forward or backward during NTP adjustments, either expiring the cache instantly or pinning stale values. `time.monotonic()` always moves forward at a steady rate.

**Q: Why cache `0` when `celery.control.inspect().active()` fails?**  
If the broker is slow or down, uncached retries turn every health probe into a 1-second blocking call. Caching the failure for the TTL window protects the API threadpool and broker while still surfacing `"celery_workers": 0` and `"status": "degraded"`.

**Q: Why check `broker_url` separately from `REDIS_URL`?**  
In production (and Docker Compose), Celery's broker often lives on a different Redis DB or host than the app's Pub/Sub Redis. Pinging only `REDIS_URL` creates a false green when the broker itself is unreachable.
