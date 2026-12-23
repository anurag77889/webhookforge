# SSRF & Egress Validation Hardening — Break & Fix Notes

**Area:** [app/services/egress.py](../../app/services/egress.py), [app/tasks/deliver.py](../../app/tasks/deliver.py), [app/api/subscriptions.py](../../app/api/subscriptions.py)  
**Verified with:** `ruff check`, `mypy app/` (31 files), `pytest --cov=app` (`80 passed`, `96%` coverage) on Python 3.12 (Docker)

---

## 1. What We Broke & Fixed

| # | Bug / Attack | Root Cause | Fix | Verified By |
|---|---|---|---|---|
| 1 | **CGNAT / metadata SSRF bypass** (`100.64.0.1`, `100.100.100.200`) | Denylist checked 6 `ipaddress` flags; RFC 6598 (`100.64.0.0/10`) has `is_private=False` and `is_global=False`. | Switched to allowlist (`ip.is_global`). | `test_rejects_disallowed_ip_addresses[100.64.0.1]` & `[100.100.100.200]` |
| 2 | **Multicast bypass in Python 3.12** (`224.0.0.1`) | Python 3.12 reports `is_global=True` for multicast `224.0.0.1`. | Added `and not ip.is_multicast` in `_is_allowed_ip`. | `test_rejects_disallowed_ip_addresses[224.0.0.1]` |
| 3 | **IPv4-mapped IPv6 & NAT64 edge cases** (`::ffff:100.64.0.1`, `64:ff9b::127.0.0.1`) | Wrapped IPv4 addresses can evade naive IPv6 checks; NAT64 `64:ff9b::/96` reported `is_global=True` on Python 3.10. | Unwrapped `ip.ipv4_mapped`; blocked `_NAT64_WELL_KNOWN` (`64:ff9b::/96`) and `_NAT64_LOCAL` (`64:ff9b:1::/48`). | Code review in `_is_allowed_ip` |
| 4 | **Transient DNS failures dead-lettered immediately** | `socket.gaierror` and empty `addr_info` raised `EgressValidationError`, which triggered `_dead_letter()` with 0 retries. | Added sibling `EgressResolutionError(ValueError)`; routed it through `deliver_webhook`'s retry/backoff path while keeping `400` on `POST /subscriptions`. | `test_dns_resolution_error_schedules_retry_without_dlq`, `test_rejects_dns_resolution_failure` |
| 5 | **Embedded URL credentials accepted** (`https://user:pass@host/hook`) | `validate_egress_url` ignored `parsed.username`/`parsed.password`; nested `if` initially skipped checks when hostname was present. | Split into two checks: reject missing `hostname` and reject `username is not None or password is not None`. | Code review in `validate_egress_url` |
| 6 | **`allow_private=True` bypassed HTTPS check** | Early `if allow_private: return` ran before `if parsed.scheme != "https":`. | Moved scheme check above the `allow_private` bypass so HTTPS is still enforced. | `test_allow_private_bypass_skips_dns_and_ip_checks` |
| 7 | **Redirects** | Relying on library defaults is fragile. | Explicitly passed `follow_redirects=False` to `httpx.Client`. | [app/tasks/deliver.py](../../app/tasks/deliver.py) |

---

## 2. Known Remaining Gap (Good Follow-Up Talking Point)

- **DNS Rebinding (TOCTOU):** `validate_egress_url` resolves DNS and discards the IP; `httpx.Client.post` resolves DNS a second time. A TTL=0 attacker DNS server can return a public IP first and `169.254.169.254` second.
  - *Next-level fix:* Return the validated IP, connect directly to it, keep the original `Host` header, and set TLS `sni_hostname`.
- **Unbounded DNS lookup:** `socket.getaddrinfo` ignores `httpx`'s timeout and can stall the worker until `task_soft_time_limit=30`.
- **Prod guardrail on `ALLOW_PRIVATE_EGRESS`:** Add an environment check that refuses startup if `ALLOW_PRIVATE_EGRESS=True` in production.

---

## 3. Interview-Ready Q&A

**Q: Why use an allowlist (`ip.is_global`) instead of a denylist (`is_private`, `is_loopback`, ...)?**  
Denylists fail open. We reproduced this live: `100.64.0.1` and `100.100.100.200` (RFC 6598 CGNAT/cloud metadata) passed all 6 flags even though `is_global=False`. Switching to `is_global` fails closed—and testing in Python 3.12 caught that multicast (`224.0.0.1`) also needed explicit `and not ip.is_multicast`.

**Q: Why validate at both subscription registration and delivery time?**  
Registration (`POST /subscriptions`) fails fast with `400` for bad inputs and typos. Re-validating at delivery time (`deliver_webhook`) catches DNS changes that happen after registration.

**Q: Why separate `EgressResolutionError` from `EgressValidationError`?**  
Policy violations (HTTP scheme, private IP, URL credentials) are permanent—retrying wastes worker capacity, so they dead-letter immediately. DNS errors (`socket.gaierror`) are often transient, so they should share the normal exponential-backoff retry path. Making them sibling `ValueError` subclasses ensures an `except EgressValidationError` block can never swallow a retryable DNS error.

**Q: Why block IPv4-mapped IPv6 and NAT64 prefixes?**  
Attackers can encode internal IPv4 targets inside IPv6 literals (`::ffff:100.64.0.1`, `64:ff9b::127.0.0.1`). Unwrapping `ipv4_mapped` and rejecting NAT64 prefixes ensures the same IPv4 policy applies regardless of address family or Python version.

**Q: What SSRF risk still remains, and how would you eliminate it?**  
DNS rebinding (TOCTOU) between `socket.getaddrinfo` and `httpx.Client.post`. Eliminate it by pinning the connection to the validated IP while preserving the `Host` header and TLS SNI (`sni_hostname`).
