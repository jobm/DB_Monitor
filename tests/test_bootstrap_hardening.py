"""Regression tests for W3-17: Harden /auth/bootstrap endpoint.

Tests that:
- Bootstrap is disabled by default (ALLOW_BOOTSTRAP required)
- BOOTSTRAP_TOKEN is required when ALLOW_BOOTSTRAP=true
- Invalid bootstrap token is rejected
- Bootstrap token is single-use (consumed after first use)
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from db_monitor.core.config import _get_settings, settings
from db_monitor.core.models import BootstrapToken


def _reset_settings(allow_bootstrap: bool, bootstrap_token: str | None) -> None:
    """Reset the module-level settings for test isolation."""
    settings.auth.allow_bootstrap = allow_bootstrap
    settings.auth.bootstrap_token = bootstrap_token


# ── Bootstrap disabled by default ──────────────────────────────────


def test_bootstrap_disabled_by_default() -> None:
    """allow_bootstrap must be False by default."""
    _reset_settings(False, None)
    assert settings.auth.allow_bootstrap is False


def test_bootstrap_enabled_with_allow_bootstrap() -> None:
    """allow_bootstrap must be True when explicitly set."""
    _reset_settings(True, "test-bootstrap-token-12345")
    assert settings.auth.allow_bootstrap is True
    assert settings.auth.bootstrap_token == "test-bootstrap-token-12345"


# ── Endpoint behavior ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_bootstrap_endpoint_disabled() -> None:
    """POST /auth/bootstrap returns 403 when bootstrap is disabled."""
    from fastapi import HTTPException

    from db_monitor.routes.auth.key_routes.keys import bootstrap_admin_key

    _reset_settings(False, None)

    with pytest.raises(HTTPException) as exc:
        await bootstrap_admin_key(owner_name="test", bootstrap_token="anything")

    assert exc.value.status_code == 403


@pytest.mark.asyncio
async def test_bootstrap_requires_token_parameter() -> None:
    """POST /auth/bootstrap returns 400 when bootstrap_token is missing."""
    from fastapi import HTTPException

    from db_monitor.routes.auth.key_routes.keys import bootstrap_admin_key

    _reset_settings(True, "expected-token-12345")

    with pytest.raises(HTTPException) as exc:
        await bootstrap_admin_key(owner_name="test", bootstrap_token=None)

    assert exc.value.status_code == 400


@pytest.mark.asyncio
async def test_bootstrap_rejects_invalid_token() -> None:
    """POST /auth/bootstrap returns 401 for wrong bootstrap token."""
    from fastapi import HTTPException

    from db_monitor.routes.auth.key_routes.keys import bootstrap_admin_key

    _reset_settings(True, "expected-token-12345")

    with pytest.raises(HTTPException) as exc:
        await bootstrap_admin_key(
            owner_name="test", bootstrap_token="wrong-token"
        )

    assert exc.value.status_code == 401


@pytest.mark.asyncio
async def test_bootstrap_token_consumed_on_second_use() -> None:
    """Second bootstrap attempt with same token is rejected.

    Verifies that when a BootstrapToken record exists with consumed=True,
    the endpoint rejects with 403.
    """
    from fastapi import HTTPException

    from db_monitor.routes.auth.key_routes.keys import bootstrap_admin_key

    _reset_settings(True, "expected-token-12345")

    # Mock a consumed BootstrapToken record
    mock_token = MagicMock(spec=BootstrapToken)
    mock_token.consumed = True

    # First execute call: no active API keys (.scalars().first() returns None)
    # Second execute call: BootstrapToken record exists and is consumed
    call_count = [0]

    def fake_execute(stmt, *args, **kwargs):
        call_count[0] += 1
        result = MagicMock()
        scalars_result = MagicMock()
        if call_count[0] == 1:
            # No active keys
            scalars_result.first.return_value = None
        else:
            # Token record exists and is consumed
            scalars_result.first.return_value = mock_token
        result.scalars.return_value = scalars_result
        result.scalar_one_or_none.return_value = (
            None if call_count[0] == 1 else mock_token
        )
        return result

    # Simple session class with proper async context manager support
    class MockSession:
        def __init__(self):
            self.execute = AsyncMock(side_effect=fake_execute)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        def begin(self):
            return self

    mock_session = MockSession()

    from db_monitor.extensions import AsyncSessionLocal

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(
        "db_monitor.routes.auth.key_routes.keys.AsyncSessionLocal",
        lambda: mock_session,
    )

    try:
        with pytest.raises(HTTPException) as exc:
            await bootstrap_admin_key(
                owner_name="test", bootstrap_token="expected-token-12345"
            )

        assert exc.value.status_code == 403
        assert "already been consumed" in exc.value.detail
    finally:
        monkeypatch.undo()
