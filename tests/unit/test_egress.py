"""Unit tests for SSRF egress URL validation (ADR-005)."""

import socket
from unittest.mock import patch

import pytest

from app.services.egress import EgressResolutionError, EgressValidationError, validate_egress_url


def _addr_info(*ips: str):
    return [(socket.AF_INET6 if ":" in ip else socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, 443)) for ip in ips]


@pytest.mark.parametrize(
    "ip",
    [
        "127.0.0.1",
        "10.0.0.1",
        "172.16.0.5",
        "192.168.1.10",
        "169.254.169.254",
        "224.0.0.1",
        "0.0.0.0",
        "240.0.0.1",
        "::1",
        "100.64.0.1",
        "100.100.100.200"
    ],
)
def test_rejects_disallowed_ip_addresses(ip: str) -> None:
    with patch("app.services.egress.socket.getaddrinfo", return_value=_addr_info(ip)):
        with pytest.raises(EgressValidationError, match="disallowed IP"):
            validate_egress_url("https://hooks.example.com/webhook")


def test_accepts_public_ip_address() -> None:
    with patch("app.services.egress.socket.getaddrinfo", return_value=_addr_info("93.184.216.34")):
        validate_egress_url("https://hooks.example.com/webhook")


def test_rejects_if_any_resolved_ip_is_disallowed() -> None:
    with patch(
        "app.services.egress.socket.getaddrinfo",
        return_value=_addr_info("93.184.216.34", "10.0.0.8"),
    ):
        with pytest.raises(EgressValidationError, match="disallowed IP"):
            validate_egress_url("https://hooks.example.com/webhook")


def test_rejects_dns_resolution_failure() -> None:
    with patch("app.services.egress.socket.getaddrinfo", side_effect=socket.gaierror("NXDOMAIN")):
        with pytest.raises(EgressResolutionError, match="Failed to resolve"):
            validate_egress_url("https://nonexistent.invalid/webhook")


def test_rejects_non_https_when_private_not_allowed() -> None:
    with pytest.raises(EgressValidationError, match="must use HTTPS"):
        validate_egress_url("http://hooks.example.com/webhook")


def test_allow_private_bypass_skips_dns_and_ip_checks() -> None:
    with patch("app.services.egress.socket.getaddrinfo") as mock_dns:
        validate_egress_url("https://127.0.0.1:9000/webhook", allow_private=True)
    mock_dns.assert_not_called()
