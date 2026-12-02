"""Regression tests for W3-16: Move WebSocket token out of query string.

Tests that session tokens can be transmitted via the WebSocket
Sec-WebSocket-Protocol subprotocol header instead of query string,
preventing token leakage in URL logs.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

import db_monitor.main as main
from db_monitor.core.models import ApiKey


class FakeWebSocket:
    """Minimal WebSocket test double for auth failure handling."""

    def __init__(self, headers: dict[str, str] | None = None) -> None:
        self.headers = headers or {}
        self.close_code: int | None = None
        self.close_reason: str | None = None

    async def close(self, code: int, reason: str) -> None:
        self.close_code = code
        self.close_reason = reason


def _make_api_key() -> ApiKey:
    return ApiKey(
        id=7,
        key_hash="hash",
        owner_name="ops",
        role="admin",
        tenant_id="tenant-a",
        is_active=True,
    )


# ── Subprotocol token extraction ───────────────────────────────────


@pytest.mark.anyio
async def test_ws_subprotocol_token_passed_to_auth(monkeypatch: pytest.MonkeyPatch) -> None:
    """Session token from Sec-WebSocket-Protocol header reaches auth."""
    captured: dict[str, object] = {}

    async def fake_authenticate_credentials(**kwargs):
        captured["session_token"] = kwargs.get("session_token")
        captured["expected_type"] = kwargs.get("expected_token_type")
        return None  # causes early close

    monkeypatch.setattr(main, "authenticate_credentials", fake_authenticate_credentials)

    websocket = FakeWebSocket(
        headers={"sec-websocket-protocol": "dbm.session,subproto-token-123"}
    )
    await main.ws_events(websocket, session_token=None)

    assert captured["session_token"] == "subproto-token-123"
    assert captured["expected_type"] == "ws"
    assert websocket.close_code == 4001  # auth returns None -> closed


@pytest.mark.anyio
async def test_ws_subprotocol_takes_precedence_over_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Subprotocol token overrides query string token."""
    captured: dict[str, object] = {}

    async def fake_authenticate_credentials(**kwargs):
        captured["session_token"] = kwargs.get("session_token")
        return None

    monkeypatch.setattr(main, "authenticate_credentials", fake_authenticate_credentials)

    websocket = FakeWebSocket(
        headers={"sec-websocket-protocol": "dbm.session,subproto-token"}
    )
    await main.ws_events(websocket, session_token="query-token")

    assert captured["session_token"] == "subproto-token"


@pytest.mark.anyio
async def test_ws_query_string_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Query string token works when no subprotocol header is present."""
    captured: dict[str, object] = {}

    async def fake_authenticate_credentials(**kwargs):
        captured["session_token"] = kwargs.get("session_token")
        return None

    monkeypatch.setattr(main, "authenticate_credentials", fake_authenticate_credentials)

    websocket = FakeWebSocket(headers={})
    await main.ws_events(websocket, session_token="query-token")

    assert captured["session_token"] == "query-token"


@pytest.mark.anyio
async def test_ws_invalid_subprotocol_token_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invalid subprotocol token results in 4001 close."""
    async def fake_authenticate_credentials(**_kwargs):
        return None

    monkeypatch.setattr(main, "authenticate_credentials", fake_authenticate_credentials)

    websocket = FakeWebSocket(
        headers={"sec-websocket-protocol": "dbm.session,invalid-token"}
    )
    await main.ws_events(websocket, session_token=None)

    assert websocket.close_code == 4001
    assert websocket.close_reason == "Invalid API key"


@pytest.mark.anyio
async def test_ws_subprotocol_without_token_part(monkeypatch: pytest.MonkeyPatch) -> None:
    """Subprotocol header with only 'dbm.session' (no token) falls back to query."""
    captured: dict[str, object] = {}

    async def fake_authenticate_credentials(**kwargs):
        captured["session_token"] = kwargs.get("session_token")
        return None

    monkeypatch.setattr(main, "authenticate_credentials", fake_authenticate_credentials)

    websocket = FakeWebSocket(
        headers={"sec-websocket-protocol": "dbm.session"}
    )
    await main.ws_events(websocket, session_token="fallback-token")

    assert captured["session_token"] == "fallback-token"


@pytest.mark.anyio
async def test_ws_no_token_no_auth(monkeypatch: pytest.MonkeyPatch) -> None:
    """No token at all results in 4001 close."""
    async def fake_authenticate_credentials(**_kwargs):
        return None

    monkeypatch.setattr(main, "authenticate_credentials", fake_authenticate_credentials)

    websocket = FakeWebSocket(headers={})
    await main.ws_events(websocket, session_token=None)

    assert websocket.close_code == 4001
    assert websocket.close_reason == "Invalid API key"
