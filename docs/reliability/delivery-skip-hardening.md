# Delivery Skip & Deactivation Race Hardening — Break & Fix Notes

**Area:** [app/services/delivery.py](../../app/services/delivery.py), [app/tasks/deliver.py](../../app/tasks/deliver.py), [tests/unit/test_deliver_task.py](../../tests/unit/test_deliver_task.py)  
**Verified with:** `ruff check`, `mypy app/` (31 files), `pytest --cov=app` (`88 passed`, `96%` coverage) on Python 3.12 (Docker)

---

## 1. What We Broke & Fixed

| # | Bug / Failure Mode | Root Cause | Fix | Verified By |
|---|---|---|---|---|
| **D1** | **Invisible delivery skips** | When `deliver_webhook` caught `DeliveryTargetMissingError` or `SubscriptionInactiveError`, it only logged `delivery_skipped` and returned—leaving no Pub/Sub event for dashboards or operators. | Published `publish_status_update(event_id, subscription_id, "skipped", attempt_number=attempt_number)` on both skip paths without touching `delivery_attempts` (avoiding FK `IntegrityError` on missing targets and keeping the DB status check constraint unchanged). | `test_skips_missing_or_inactive_target_without_retry_or_dlq` |
| **D2** | **Deactivation race window** | `build_signed_request` checked `subscription.active == True`, closed the session, and then waited on `validate_egress_url` (DNS) before sending the HTTP request—leaving a window where a deactivated subscription still received the webhook. | Added lightweight `is_subscription_active(subscription_id) -> bool` helper (`SELECT active FROM subscriptions WHERE id = ...`) and re-checked it immediately after `validate_egress_url` and right before `httpx.Client.post(...)`. If inactive, logs `delivery_skipped`, publishes `"skipped"`, and returns cleanly. | `test_skips_when_subscription_deactivated_after_egress_check` |

---

## 2. Known Remaining Trade-Off (Good Follow-Up Talking Point)

- **Microsecond in-flight race window:** A `DELETE /subscriptions/{id}` that commits *between* `is_subscription_active()` and the remote server receiving the HTTP bytes can still result in one final delivery. We intentionally do **not** hold a DB row lock across an external 5s HTTP call—that would exhaust DB connections and stall API writes whenever a subscriber is slow.
- **Skip persistence:** `"skipped"` is emitted to Redis Pub/Sub and structured logs only, not persisted in `delivery_attempts` (whose `CHECK` constraint currently allows `pending`, `in_progress`, `success`, `failed`, `dead_lettered`).

---

## 3. Interview-Ready Q&A

**Q: Why not hold a `SELECT ... FOR UPDATE` lock while sending the webhook to prevent the deactivation race?**  
Never hold a database lock across an external network call. A slow subscriber (up to 5s timeout) would pin a Postgres connection and lock row updates, turning a subscriber outage into a database outage. A fast re-check right before opening the HTTP socket shrinks the race window to sub-millisecond without locking.

**Q: Why emit `"skipped"` to Redis Pub/Sub instead of inserting a row in `delivery_attempts`?**  
For `DeliveryTargetMissingError`, inserting into `delivery_attempts` would violate foreign-key constraints (`event_id` / `subscription_id`). And keeping `"skipped"` in Pub/Sub + structured logs avoids altering the existing `CHECK` constraint on `delivery_attempts.status` while still giving dashboards immediate visibility.

**Q: What does `is_subscription_active` return if the subscription was hard-deleted?**  
`session.scalar(...)` returns `None`, and `bool(None)` returns `False`—so both deactivated and deleted subscriptions cleanly skip delivery.
