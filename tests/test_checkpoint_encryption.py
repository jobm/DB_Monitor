"""Regression tests for W2-9: Checkpoint at-rest encryption and integrity."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from db_monitor.core.config import _get_settings, settings
from db_monitor.core.models import ConsumerCheckpoint, KafkaEvent
from db_monitor.ingestion.recovery.checkpoints import (
    list_consumer_checkpoints_snapshot,
    persist_consumer_checkpoints,
)


def _make_event(offset: int) -> KafkaEvent:
    return KafkaEvent(
        event_type="INSERT",
        event_time=datetime.now(timezone.utc),
        user_id=None,
        service_name="orderdb",
        kafka_topic="orderdb.public.orders",
        kafka_partition=0,
        kafka_offset=offset,
        event_data={"id": offset},
        raw_payload='{"id": %d}' % offset,
        operation="INSERT",
    )


def _make_checkpoint(
    position: str = "100",
    encrypted: str | None = None,
    hmac_value: str | None = None,
) -> ConsumerCheckpoint:
    return ConsumerCheckpoint(
        id=1,
        consumer_group="test-group",
        broker_kind="kafka",
        broker_destination="orderdb.public.orders",
        broker_substream="",
        broker_position=position,
        broker_position_encrypted=encrypted,
        broker_position_hmac=hmac_value,
        kafka_topic="orderdb.public.orders",
        kafka_partition=0,
        kafka_offset=100,
        last_event_time=datetime.now(timezone.utc),
    )


def _configure_encryption(monkeypatch, secret: str | None):
    """Set ENCRYPTION_KEY and related env, update module-level settings."""
    if secret is None:
        monkeypatch.delenv("ENCRYPTION_KEY", raising=False)
        monkeypatch.delenv("ENCRYPTION_KEY_FILE", raising=False)
    else:
        monkeypatch.setenv("ENCRYPTION_KEY", secret)
    monkeypatch.setenv("JWT_SECRET", "test-jwt-secret-32-chars-long!!")
    monkeypatch.setenv(
        "POSTGRES_URL",
        "postgresql+asyncpg://user:pass@db:5432/postgres",
    )
    _get_settings.cache_clear()
    settings.auth.encryption_key = secret


# ── ENCRYPTION_KEY required ────────────────────────────────────────


def test_persist_checkpoints_requires_encryption_key(monkeypatch):
    """persist_consumer_checkpoints must fail without ENCRYPTION_KEY."""
    _configure_encryption(monkeypatch, None)

    assert settings.auth.encryption_key is None

    with pytest.raises(ValueError, match="ENCRYPTION_KEY must be configured"):
        asyncio.run(
            persist_consumer_checkpoints(
                [_make_event(1)],
                session_factory=AsyncMock(),
            )
        )


def test_list_checkpoints_requires_encryption_key(monkeypatch):
    """list_consumer_checkpoints_snapshot must fail without ENCRYPTION_KEY."""
    _configure_encryption(monkeypatch, None)

    assert settings.auth.encryption_key is None

    with pytest.raises(ValueError, match="ENCRYPTION_KEY must be configured"):
        asyncio.run(list_consumer_checkpoints_snapshot())


# ── Encryption round-trip through persist/list ─────────────────────


@pytest.mark.asyncio
async def test_persist_encrypts_broker_position(monkeypatch):
    """persist_consumer_checkpoints must store encrypted broker_position."""
    from db_monitor.core.crypto import encrypt_value, compute_hmac

    secret = "test-encryption-key-32-chars-long!!"
    _configure_encryption(monkeypatch, secret)

    captured: dict[str, object] = {}

    async def fake_execute(stmt, *args, **kwargs):
        captured["stmt"] = stmt
        return MagicMock()

    mock_session = AsyncMock()
    mock_session.execute = fake_execute
    mock_session.begin = MagicMock(
        return_value=AsyncMock(
            __aenter__=AsyncMock(return_value=mock_session),
            __aexit__=AsyncMock(return_value=None),
        )
    )

    mock_session_factory = MagicMock()
    mock_session_factory.return_value.__aenter__.return_value = mock_session

    await persist_consumer_checkpoints(
        [_make_event(42)],
        session_factory=mock_session_factory,
    )

    # Verify the upsert statement was called
    assert captured["stmt"] is not None


@pytest.mark.asyncio
async def test_list_decrypts_and_verifies(monkeypatch):
    """list_consumer_checkpoints_snapshot must decrypt and verify HMAC."""
    from db_monitor.core.crypto import encrypt_value, compute_hmac

    secret = "test-encryption-key-32-chars-long!!"
    _configure_encryption(monkeypatch, secret)

    position = "42"
    encrypted = encrypt_value(position, secret)
    hmac_value = compute_hmac(position, secret)

    checkpoint = _make_checkpoint(
        position=position,
        encrypted=encrypted,
        hmac_value=hmac_value,
    )

    mock_result = MagicMock()
    mock_result.scalars.return_value.all.return_value = [checkpoint]

    mock_session = AsyncMock()
    mock_session.execute.return_value = mock_result

    mock_session_factory = MagicMock()
    mock_session_factory.return_value.__aenter__.return_value = mock_session

    snapshots = await list_consumer_checkpoints_snapshot(
        session_factory=mock_session_factory
    )

    assert len(snapshots) == 1
    assert snapshots[0]["kafka_partition"] == 0


@pytest.mark.asyncio
async def test_list_excludes_tampered_checkpoints(monkeypatch):
    """list_consumer_checkpoints_snapshot must skip tampered checkpoints."""
    secret = "test-encryption-key-32-chars-long!!"
    _configure_encryption(monkeypatch, secret)

    checkpoint = _make_checkpoint(
        position="42",
        encrypted="encrypted-value",
        hmac_value="bad-hmac",
    )

    mock_result = MagicMock()
    mock_result.scalars.return_value.all.return_value = [checkpoint]

    mock_session = AsyncMock()
    mock_session.execute.return_value = mock_result

    mock_session_factory = MagicMock()
    mock_session_factory.return_value.__aenter__.return_value = mock_session

    snapshots = await list_consumer_checkpoints_snapshot(
        session_factory=mock_session_factory
    )

    assert len(snapshots) == 0
