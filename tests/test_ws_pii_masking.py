"""Regression tests for W3-13: WebSocket field-level PII filtering.

Verifies that sensitive fields are masked before WebSocket broadcast
and that tenant scope is enforced.
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from types import ModuleType

import pytest

from db_monitor.ingestion.event_pipeline import (
    EventPipeline,
    EventPipelineConfig,
    event_pipeline,
)
from db_monitor.ws_manager import WebSocketManager


class _FakeWebSocket:
    def __init__(self, name: str) -> None:
        self.name = name
        self.accepted = False
        self.messages: list[dict] = []

    async def accept(self) -> None:
        self.accepted = True

    async def send_text(self, payload: str) -> None:
        self.messages.append(json.loads(payload))


@contextmanager
def _mask_fields(monkeypatch: pytest.MonkeyPatch, fields: str):
    """Temporarily set TRANSFORM_MASK_FIELDS and rebuild pipeline config."""
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", fields)
    old_config = event_pipeline.config
    event_pipeline.config = EventPipelineConfig()
    try:
        yield
    finally:
        event_pipeline.config = old_config


def _make_manager() -> WebSocketManager:
    return WebSocketManager()


# ── PII masking in broadcast ───────────────────────────────────────


@pytest.mark.anyio
async def test_ws_broadcast_masks_user_id(monkeypatch: pytest.MonkeyPatch) -> None:
    """user_id must be masked in WebSocket broadcast when configured."""
    with _mask_fields(monkeypatch, "user_id,password,ssn,credit_card"):
        manager = _make_manager()
        admin = _FakeWebSocket("admin")
        await manager.connect(admin, 1, tenant_id=None)

        message = {
            "type": "new_event",
            "event": {
                "id": 1,
                "user_id": "alice@example.com",
                "service_name": "orderdb",
                "event_data": {"id": 42},
            },
        }

        await manager.broadcast(message, tenant_id="orderdb")

        assert len(admin.messages) == 1
        assert admin.messages[0]["event"]["user_id"] == "***MASKED***"
        assert admin.messages[0]["event"]["id"] == 1


@pytest.mark.anyio
async def test_ws_broadcast_masks_event_data_recursively(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PII fields nested in event_data must be masked."""
    with _mask_fields(monkeypatch, "user_id,password,ssn,credit_card"):
        manager = _make_manager()
        admin = _FakeWebSocket("admin")
        await manager.connect(admin, 1, tenant_id=None)

        message = {
            "type": "new_event",
            "event": {
                "id": 2,
                "user_id": "bob",
                "service_name": "orderdb",
                "event_data": {
                    "order_id": 99,
                    "password": "secret123",
                    "customer": {"ssn": "123-45-6789", "name": "Bob"},
                },
            },
        }

        await manager.broadcast(message, tenant_id="orderdb")

        payload = admin.messages[0]
        assert payload["event"]["event_data"]["password"] == "***MASKED***"
        assert payload["event"]["event_data"]["customer"]["ssn"] == "***MASKED***"
        assert payload["event"]["event_data"]["order_id"] == 99
        assert payload["event"]["event_data"]["customer"]["name"] == "Bob"


@pytest.mark.anyio
async def test_ws_broadcast_masks_row_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PII fields in row_identity must be masked."""
    with _mask_fields(monkeypatch, "user_id,password,ssn,credit_card"):
        manager = _make_manager()
        admin = _FakeWebSocket("admin")
        await manager.connect(admin, 1, tenant_id=None)

        message = {
            "type": "new_event",
            "event": {
                "id": 3,
                "user_id": "carol",
                "service_name": "inventory",
                "row_identity": {"credit_card": "4111-1111", "sku": "ABC-123"},
            },
        }

        await manager.broadcast(message, tenant_id="inventory")

        payload = admin.messages[0]
        assert payload["event"]["row_identity"]["credit_card"] == "***MASKED***"
        assert payload["event"]["row_identity"]["sku"] == "ABC-123"


@pytest.mark.anyio
async def test_ws_broadcast_no_mask_fields_passthrough(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When mask fields are empty, payload passes through unchanged."""
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", "")
    old_config = event_pipeline.config
    event_pipeline.config = EventPipelineConfig()
    try:
        manager = _make_manager()
        admin = _FakeWebSocket("admin")
        await manager.connect(admin, 1, tenant_id=None)

        message = {
            "type": "new_event",
            "event": {
                "id": 4,
                "user_id": "dave",
                "service_name": "orderdb",
                "event_data": {"password": "secret"},
            },
        }

        await manager.broadcast(message, tenant_id="orderdb")

        payload = admin.messages[0]
        assert payload["event"]["user_id"] == "dave"
        assert payload["event"]["event_data"]["password"] == "secret"
    finally:
        event_pipeline.config = old_config


# ── Tenant authorization ───────────────────────────────────────────


@pytest.mark.anyio
async def test_ws_tenant_scope_enforced_with_masking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Masking must not break tenant-scoped broadcast."""
    with _mask_fields(monkeypatch, "user_id,password,ssn,credit_card"):
        manager = _make_manager()
        admin = _FakeWebSocket("admin")
        tenant_a = _FakeWebSocket("tenant-a")
        tenant_b = _FakeWebSocket("tenant-b")

        await manager.connect(admin, 1, tenant_id=None)
        await manager.connect(tenant_a, 2, tenant_id="tenant-a")
        await manager.connect(tenant_b, 3, tenant_id="tenant-b")

        message = {
            "type": "new_event",
            "event": {
                "id": 5,
                "user_id": "user-a",
                "service_name": "tenant-a",
                "event_data": {"password": "secret"},
            },
        }

        await manager.broadcast(message, tenant_id="tenant-a")

        assert len(admin.messages) == 1
        assert admin.messages[0]["event"]["user_id"] == "***MASKED***"
        assert len(tenant_a.messages) == 1
        assert (
            tenant_a.messages[0]["event"]["event_data"]["password"]
            == "***MASKED***"
        )
        assert len(tenant_b.messages) == 0
