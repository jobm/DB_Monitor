"""Regression tests for W3-14: Consumer lag circuit breaker / WAL retention guard.

Tests WAL replication slot monitoring and consumer lag threshold logic.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from db_monitor.consumer.wal_monitor import (
    check_all_slots_wal_retention,
    check_slot_wal_retention,
)


# ── check_slot_wal_retention ───────────────────────────────────────


@pytest.mark.asyncio
async def test_check_slot_wal_retention_found() -> None:
    """Found slot returns complete info dict."""
    row = (
        "test_slot",
        True,
        "0/123456",
        "0/123000",
        None,
        "reserved",
        10 * 1024 * 1024,  # 10 MB
    )

    mock_result = MagicMock()
    mock_result.fetchone.return_value = row

    mock_session = AsyncMock()
    mock_session.execute.return_value = mock_result

    info = await check_slot_wal_retention(mock_session, "test_slot")

    assert info["slot_name"] == "test_slot"
    assert info["active"] is True
    assert info["wal_retained_mb"] == 10.0
    assert info["exceeds_limit"] is False


@pytest.mark.asyncio
async def test_check_slot_wal_retention_not_found() -> None:
    """Missing slot returns error info."""
    mock_result = MagicMock()
    mock_result.fetchone.return_value = None

    mock_session = AsyncMock()
    mock_session.execute.return_value = mock_result

    info = await check_slot_wal_retention(mock_session, "missing_slot")

    assert info["slot_name"] == "missing_slot"
    assert "error" in info
    assert info["exceeds_limit"] is False


@pytest.mark.asyncio
async def test_check_slot_wal_retention_exceeds_limit() -> None:
    """Slot with WAL over limit reports exceeds_limit=True."""
    row = (
        "test_slot",
        True,
        "0/123456",
        "0/123000",
        None,
        "reserved",
        100 * 1024 * 1024,  # 100 MB
    )

    mock_result = MagicMock()
    mock_result.fetchone.return_value = row

    mock_session = AsyncMock()
    mock_session.execute.return_value = mock_result

    info = await check_slot_wal_retention(
        mock_session, "test_slot", max_wal_keep_size_mb=50
    )

    assert info["wal_retained_mb"] == 100.0
    assert info["exceeds_limit"] is True


@pytest.mark.asyncio
async def test_check_slot_wal_retention_no_limit() -> None:
    """Without max_wal_keep_size_mb, exceeds_limit is always False."""
    row = (
        "test_slot",
        True,
        "0/123456",
        "0/123000",
        None,
        "reserved",
        100 * 1024 * 1024,  # 100 MB
    )

    mock_result = MagicMock()
    mock_result.fetchone.return_value = row

    mock_session = AsyncMock()
    mock_session.execute.return_value = mock_result

    info = await check_slot_wal_retention(mock_session, "test_slot")

    assert info["wal_retained_mb"] == 100.0
    assert info["exceeds_limit"] is False


# ── check_all_slots_wal_retention ──────────────────────────────────


@pytest.mark.asyncio
async def test_check_all_slots_wal_retention_multiple() -> None:
    """All slots are checked and returned."""
    slot_a_row = (
        "slot_a",
        True,
        "0/100",
        "0/100",
        None,
        "reserved",
        5 * 1024 * 1024,
    )
    slot_b_row = (
        "slot_b",
        True,
        "0/200",
        "0/200",
        None,
        "reserved",
        20 * 1024 * 1024,
    )

    list_result = MagicMock()
    list_result.fetchall.return_value = [("slot_a",), ("slot_b",)]

    call_count = [0]

    async def fake_execute(stmt, params=None):
        call_count[0] += 1
        result = MagicMock()
        if call_count[0] == 1:
            # First call: list all slots
            result.fetchall.return_value = [("slot_a",), ("slot_b",)]
        else:
            # Subsequent calls: individual slot info
            slot_name = params.get("slot_name") if params else "unknown"
            row = slot_a_row if slot_name == "slot_a" else slot_b_row
            result.fetchone.return_value = row
        return result

    mock_session = AsyncMock()
    mock_session.execute = fake_execute

    infos = await check_all_slots_wal_retention(
        mock_session, max_wal_keep_size_mb=10
    )

    assert len(infos) == 2
    slot_names = {info["slot_name"] for info in infos}
    assert slot_names == {"slot_a", "slot_b"}


# ── Consumer lag threshold ─────────────────────────────────────────


def test_consumer_pause_lag_threshold_default() -> None:
    """Default consumer_pause_lag_threshold is 5000."""
    from db_monitor.core.config import AppSettings

    settings = AppSettings()
    assert settings.consumer_pause_lag_threshold == 5000


def test_max_slot_wal_keep_size_default_none() -> None:
    """Default max_slot_wal_keep_size is None (no limit)."""
    from db_monitor.core.config import AppSettings

    settings = AppSettings()
    assert settings.max_slot_wal_keep_size is None


# ── MAX_SLOT_WAL_KEEP_SIZE parsing ─────────────────────────────────


def test_parse_max_slot_wal_keep_size_accepts_postgres_units() -> None:
    from db_monitor.consumer.wal_monitor import parse_max_slot_wal_keep_size

    assert parse_max_slot_wal_keep_size(None) is None
    assert parse_max_slot_wal_keep_size("") is None
    assert parse_max_slot_wal_keep_size("-1") is None
    assert parse_max_slot_wal_keep_size("512") == 512
    assert parse_max_slot_wal_keep_size("512MB") == 512
    assert parse_max_slot_wal_keep_size("1GB") == 1024
    assert parse_max_slot_wal_keep_size("2g") == 2048
    assert parse_max_slot_wal_keep_size("1TB") == 1024 * 1024


def test_parse_max_slot_wal_keep_size_rejects_garbage() -> None:
    from db_monitor.consumer.wal_monitor import parse_max_slot_wal_keep_size

    with pytest.raises(ValueError, match="Invalid MAX_SLOT_WAL_KEEP_SIZE"):
        parse_max_slot_wal_keep_size("lots")


# ── wal_retention_monitor_task ─────────────────────────────────────


@pytest.mark.asyncio
async def test_wal_retention_monitor_task_checks_slots(monkeypatch) -> None:
    """The scheduled task must actually query slots and then sleep."""
    import asyncio

    from db_monitor.consumer import wal_monitor

    calls: list[int | None] = []

    async def fake_check(_session, limit):
        calls.append(limit)
        return []

    class FakeSession:
        async def __aenter__(self):
            return object()

        async def __aexit__(self, exc_type, exc, tb):
            return None

    def factory():
        return FakeSession()

    async def stop_sleep(_seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(
        wal_monitor, "check_all_slots_wal_retention", fake_check
    )
    monkeypatch.setattr(wal_monitor.asyncio, "sleep", stop_sleep)

    with pytest.raises(asyncio.CancelledError):
        await wal_monitor.wal_retention_monitor_task(
            session_factory=factory,
            interval_seconds=0.01,
            max_wal_keep_size_mb=1024,
        )

    assert calls == [1024]


@pytest.mark.asyncio
async def test_wal_retention_monitor_task_disabled_without_session_factory(
    monkeypatch,
) -> None:
    import db_monitor.extensions as extensions
    from db_monitor.consumer import wal_monitor

    monkeypatch.setattr(extensions, "AsyncSessionLocal", None)

    await wal_monitor.wal_retention_monitor_task(
        session_factory=None, interval_seconds=0.01
    )
