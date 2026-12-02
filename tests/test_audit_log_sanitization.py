"""Regression tests for W3-15: Sanitize audit log entries.

Tests endpoint sanitization (query string stripping, path parameter
masking) and IP address masking in the audit log writer.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from db_monitor.audit_log import (
    AuditLogEntry,
    AuditLogWriter,
    _mask_ip_address,
    _sanitize_endpoint,
)


# ── _sanitize_endpoint ─────────────────────────────────────────────


def test_sanitize_endpoint_strips_query_string() -> None:
    """Query string after '?' must be removed."""
    result = _sanitize_endpoint("/admin/customers/123?token=secret&debug=1")
    assert result == "/admin/customers/{id}"


def test_sanitize_endpoint_replaces_uuid() -> None:
    """UUID path segments must be replaced with {id}."""
    result = _sanitize_endpoint(
        "/api/v1/events/550e8400-e29b-41d4-a716-446655440000"
    )
    assert result == "/api/v1/events/{id}"


def test_sanitize_endpoint_replaces_numeric_id() -> None:
    """Numeric-only path segments must be replaced with {id}."""
    result = _sanitize_endpoint("/admin/customers/42/orders")
    assert result == "/admin/customers/{id}/orders"


def test_sanitize_endpoint_keeps_static_segments() -> None:
    """Non-ID path segments must be preserved."""
    result = _sanitize_endpoint("/health/livez")
    assert result == "/health/livez"

    result = _sanitize_endpoint("/api/v1/metrics")
    assert result == "/api/v1/metrics"


def test_sanitize_endpoint_mixed_path() -> None:
    """Mixed static and parameter segments are handled correctly."""
    result = _sanitize_endpoint(
        "/api/v1/customers/550e8400-e29b-41d4-a716-446655440000/orders/789?format=json"
    )
    assert result == "/api/v1/customers/{id}/orders/{id}"


def test_sanitize_endpoint_no_params() -> None:
    """Endpoints without path params pass through unchanged."""
    result = _sanitize_endpoint("/health")
    assert result == "/health"

    result = _sanitize_endpoint("/readyz")
    assert result == "/readyz"


# ── _mask_ip_address ───────────────────────────────────────────────


def test_mask_ipv4_last_octet() -> None:
    """IPv4 last octet must be masked to 0."""
    assert _mask_ip_address("192.168.1.100") == "192.168.1.0"
    assert _mask_ip_address("10.0.0.1") == "10.0.0.0"
    assert _mask_ip_address("172.16.254.3") == "172.16.254.0"


def test_mask_ipv6_last_hextet() -> None:
    """IPv6 last non-empty hextet must be masked to 0."""
    result = _mask_ip_address("2001:db8::1")
    # After masking the last hextet, the result should end with :0
    assert result.endswith(":0")
    # All non-empty segments before the last should be preserved
    assert "2001" in result
    assert "db8" in result


def test_mask_ipv6_full_address() -> None:
    """Full IPv6 address last hextet is masked."""
    result = _mask_ip_address("2001:0db8:85a3:0000:0000:8a2e:0370:7334")
    assert result.split(":")[-1] == "0"


def test_mask_ip_address_none() -> None:
    """None input returns None."""
    assert _mask_ip_address(None) is None


def test_mask_ip_address_invalid() -> None:
    """Invalid IP address returns the original string."""
    result = _mask_ip_address("not-an-ip")
    assert result == "not-an-ip"


# ── AuditLogWriter.enqueue sanitization ────────────────────────────


@pytest.mark.asyncio
async def test_enqueue_sanitizes_endpoint_and_ip() -> None:
    """enqueue() must sanitize endpoint and IP before queuing."""
    writer = AuditLogWriter()

    entry = AuditLogEntry(
        api_key_id=1,
        endpoint="/admin/customers/42/secrets?token=abc123",
        method="GET",
        status_code=200,
        ip_address="192.168.1.100",
    )

    await writer.enqueue(entry)

    # The entry in the queue should be sanitized
    queued = writer._queue.get_nowait()
    assert queued.endpoint == "/admin/customers/{id}/secrets"
    assert "token=abc123" not in queued.endpoint
    assert "42" not in queued.endpoint
    assert queued.ip_address == "192.168.1.0"


@pytest.mark.asyncio
async def test_enqueue_ip_masking_none() -> None:
    """enqueue() with None IP address keeps None."""
    writer = AuditLogWriter()

    entry = AuditLogEntry(
        api_key_id=None,
        endpoint="/health",
        method="GET",
        status_code=200,
        ip_address=None,
    )

    await writer.enqueue(entry)

    queued = writer._queue.get_nowait()
    assert queued.ip_address is None


@pytest.mark.asyncio
async def test_enqueue_ip_masking_ipv4() -> None:
    """enqueue() masks IPv4 last octet."""
    writer = AuditLogWriter()

    entry = AuditLogEntry(
        api_key_id=1,
        endpoint="/api/v1/events",
        method="POST",
        status_code=201,
        ip_address="10.20.30.40",
    )

    await writer.enqueue(entry)

    queued = writer._queue.get_nowait()
    assert queued.ip_address == "10.20.30.0"


@pytest.mark.asyncio
async def test_audit_log_writer_singleton_sanitizes() -> None:
    """The module-level audit_log_writer sanitizes entries."""
    from db_monitor.audit_log import audit_log_writer

    # Drain any pre-existing items from the shared queue
    while not audit_log_writer._queue.empty():
        audit_log_writer._queue.get_nowait()

    entry = AuditLogEntry(
        api_key_id=1,
        endpoint="/admin/customers/999?debug=true",
        method="DELETE",
        status_code=204,
        ip_address="172.16.0.1",
    )

    await audit_log_writer.enqueue(entry)

    queued = audit_log_writer._queue.get_nowait()
    assert queued.endpoint == "/admin/customers/{id}"
    assert "debug=true" not in queued.endpoint
    assert queued.ip_address == "172.16.0.0"
