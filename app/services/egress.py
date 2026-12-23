"""Outbound webhook egress validation to prevent SSRF (ADR-005)."""

from __future__ import annotations

import ipaddress
import socket
from urllib.parse import urlparse

_NAT64_WELL_KNOWN = ipaddress.IPv6Network("64:ff9b::/96")
_NAT64_LOCAL = ipaddress.IPv6Network("64:ff9b:1::/48")

class EgressValidationError(ValueError):
    """Raised when a webhook destination fails egress safety checks."""

class EgressResolutionError(ValueError):
    """Raised when a webhook destination host fails DNS resolution."""

def _is_allowed_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Return True for globally routable IPs (unwrapping IPv4-mapped/blocking NAT64)."""
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            ip = ip.ipv4_mapped
        elif ip in _NAT64_WELL_KNOWN or ip in _NAT64_LOCAL:
            return False
    return ip.is_global and not ip.is_multicast


def validate_egress_url(url: str, *, allow_private: bool = False) -> None:
    """Validate that *url* is safe for outbound webhook delivery.

    Checks that the scheme is HTTPS and that every address returned by DNS
    resolution is a globally routable (public) IP address. Set
    ``allow_private=True`` only for local/test environments.
    """
    parsed = urlparse(url)
    if not parsed.hostname:
        raise EgressValidationError("Webhook endpoint URL must include a hostname.")

    if parsed.username is not None or parsed.password is not None:
        raise EgressValidationError("Webhook endpoint URL must not contain credentials.")

    if parsed.scheme != "https":
        raise EgressValidationError("Webhook endpoint URL must use HTTPS.")

    if allow_private:
        return

    port = parsed.port or 443
    try:
        addr_info = socket.getaddrinfo(parsed.hostname, port, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise EgressResolutionError(f"Failed to resolve endpoint host '{parsed.hostname}': {exc}") from exc

    if not addr_info:
        raise EgressResolutionError(f"Endpoint host '{parsed.hostname}' did not resolve to any IP address.")

    for entry in addr_info:
        raw_ip = entry[4][0]
        ip = ipaddress.ip_address(raw_ip)
        if not _is_allowed_ip(ip):
            raise EgressValidationError(
                f"Webhook endpoint host '{parsed.hostname}' resolves to disallowed IP address {ip}."
            )
