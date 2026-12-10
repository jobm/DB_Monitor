"""Tests for the partition change detection module.

Covers ``discover_topic_partitions``, ``PartitionChangeDetector`` change
detection logic, and ``build_security_kwargs``.  All broker interactions
are mocked so no live Kafka is required.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from db_monitor.consumer.partition_monitor import (
    DEFAULT_POLL_INTERVAL_SECONDS,
    PartitionChange,
    PartitionChangeDetector,
    build_security_kwargs,
    discover_topic_partitions,
)


# ---------------------------------------------------------------------------
# PartitionChange dataclass
# ---------------------------------------------------------------------------


def test_partition_change_fields() -> None:
    """PartitionChange captures topic, previous, current, added, removed."""
    change = PartitionChange(
        topic="orders",
        previous=[0, 1, 2],
        current=[0, 1, 2, 3, 4, 5],
        added=[3, 4, 5],
        removed=[],
    )
    assert change.topic == "orders"
    assert change.previous == [0, 1, 2]
    assert change.current == [0, 1, 2, 3, 4, 5]
    assert change.added == [3, 4, 5]
    assert change.removed == []


def test_partition_change_is_frozen() -> None:
    """PartitionChange is immutable (frozen dataclass)."""
    change = PartitionChange(
        topic="t", previous=[0], current=[0], added=[], removed=[]
    )
    with pytest.raises(AttributeError):
        change.topic = "other"


# ---------------------------------------------------------------------------
# discover_topic_partitions
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_discover_topic_partitions_returns_sorted_partitions() -> None:
    """discover_topic_partitions maps each topic to its sorted partition list."""
    mock_partition_0 = MagicMock(partition=0)
    mock_partition_1 = MagicMock(partition=1)
    mock_partition_2 = MagicMock(partition=2)

    mock_topic_meta = SimpleNamespace(
        partitions=[mock_partition_0, mock_partition_1, mock_partition_2]
    )
    mock_metadata = {"orders": mock_topic_meta}

    mock_consumer = AsyncMock()
    mock_consumer.topics = AsyncMock(return_value=mock_metadata)
    mock_consumer.start = AsyncMock()
    mock_consumer.stop = AsyncMock()

    with patch(
        "db_monitor.consumer.partition_monitor.AIOKafkaConsumer",
        return_value=mock_consumer,
    ):
        result = await discover_topic_partitions(
            bootstrap_servers=["kafka:9092"],
            topics=["orders"],
        )

    assert result == {"orders": [0, 1, 2]}
    mock_consumer.start.assert_awaited_once()
    mock_consumer.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_discover_topic_partitions_omits_missing_topics() -> None:
    """Topics not found on the broker are omitted from the result."""
    mock_topic_meta = SimpleNamespace(partitions=[MagicMock(partition=0)])
    mock_metadata = {"orders": mock_topic_meta}

    mock_consumer = AsyncMock()
    mock_consumer.topics = AsyncMock(return_value=mock_metadata)
    mock_consumer.start = AsyncMock()
    mock_consumer.stop = AsyncMock()

    with patch(
        "db_monitor.consumer.partition_monitor.AIOKafkaConsumer",
        return_value=mock_consumer,
    ):
        result = await discover_topic_partitions(
            bootstrap_servers="kafka:9092",
            topics=["orders", "missing_topic"],
        )

    assert result == {"orders": [0]}


@pytest.mark.asyncio
async def test_discover_topic_partitions_uses_security_kwargs() -> None:
    """Security kwargs are forwarded to the AIOKafkaConsumer constructor."""
    mock_topic_meta = SimpleNamespace(partitions=[])
    mock_metadata = {}

    mock_consumer = AsyncMock()
    mock_consumer.topics = AsyncMock(return_value=mock_metadata)
    mock_consumer.start = AsyncMock()
    mock_consumer.stop = AsyncMock()

    security_kwargs = {
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "SCRAM-SHA-512",
    }

    with patch(
        "db_monitor.consumer.partition_monitor.AIOKafkaConsumer",
        return_value=mock_consumer,
    ) as mock_ctor:
        await discover_topic_partitions(
            bootstrap_servers=["kafka:9092"],
            topics=["orders"],
            security_kwargs=security_kwargs,
        )

    mock_ctor.assert_called_once()
    call_kwargs = mock_ctor.call_args.kwargs
    assert call_kwargs["security_protocol"] == "SASL_SSL"
    assert call_kwargs["sasl_mechanism"] == "SCRAM-SHA-512"
    assert call_kwargs["bootstrap_servers"] == ["kafka:9092"]


# ---------------------------------------------------------------------------
# build_security_kwargs
# ---------------------------------------------------------------------------


def test_build_security_kwargs_plaintext() -> None:
    """PLAINTEXT protocol returns security_protocol only (no SSL context)."""
    with patch(
        "db_monitor.consumer.partition_monitor.settings"
    ) as mock_settings:
        mock_settings.broker.kafka_security_protocol = "PLAINTEXT"
        mock_settings.broker.kafka_ssl_context = None
        result = build_security_kwargs()
    assert result == {"security_protocol": "PLAINTEXT"}


def test_build_security_kwargs_sasl() -> None:
    """SASL protocol includes SASL mechanism and credentials."""
    with patch(
        "db_monitor.consumer.partition_monitor.settings"
    ) as mock_settings:
        mock_settings.broker.kafka_security_protocol = "SASL_SSL"
        mock_settings.broker.kafka_ssl_context = "ssl_ctx"
        mock_settings.broker.kafka_sasl_mechanism = "SCRAM-SHA-512"
        mock_settings.broker.kafka_sasl_username = "user"
        mock_settings.broker.kafka_sasl_password = "pass"
        result = build_security_kwargs()
    assert result == {
        "security_protocol": "SASL_SSL",
        "ssl_context": "ssl_ctx",
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_plain_username": "user",
        "sasl_plain_password": "pass",
    }


# ---------------------------------------------------------------------------
# PartitionChangeDetector
# ---------------------------------------------------------------------------


def _make_detector(
    topic_partitions: dict[str, list[int]] | None = None,
    **kwargs: object,
) -> PartitionChangeDetector:
    """Helper to build a detector with default-ish args."""
    return PartitionChangeDetector(
        bootstrap_servers=["kafka:9092"],
        topic_partitions=topic_partitions or {"orders": [0, 1, 2]},
        poll_interval_seconds=0.1,
        **kwargs,
    )


@pytest.mark.asyncio
async def test_detector_reports_no_change() -> None:
    """When broker partitions match the configured set, no change is reported."""
    changes: list[PartitionChange] = []

    async def fake_discover(
        *, bootstrap_servers, topics, security_kwargs=None, timeout_seconds=10.0
    ) -> dict[str, list[int]]:
        return {"orders": [0, 1, 2]}

    detector = _make_detector(on_change=lambda batch: changes.extend(batch))
    with patch(
        "db_monitor.consumer.partition_monitor.discover_topic_partitions",
        new=fake_discover,
    ):
        await detector.start()
        # Let one poll tick happen.
        await asyncio.sleep(0.25)
        await detector.stop()

    assert changes == []


@pytest.mark.asyncio
async def test_detector_reports_added_partitions() -> None:
    """New partitions on the broker are reported as added."""
    changes: list[PartitionChange] = []
    discovered_state = {"orders": [0, 1, 2]}

    async def fake_discover(
        *, bootstrap_servers, topics, security_kwargs=None, timeout_seconds=10.0
    ) -> dict[str, list[int]]:
        return dict(discovered_state)

    detector = _make_detector(on_change=lambda batch: changes.extend(batch))
    with patch(
        "db_monitor.consumer.partition_monitor.discover_topic_partitions",
        new=fake_discover,
    ):
        await detector.start()
        await asyncio.sleep(0.15)  # first poll: no change
        # Simulate broker gaining partitions 3,4,5.
        discovered_state["orders"] = [0, 1, 2, 3, 4, 5]
        await asyncio.sleep(0.25)  # second poll: change detected
        await detector.stop()

    assert len(changes) == 1
    change = changes[0]
    assert change.topic == "orders"
    assert change.previous == [0, 1, 2]
    assert change.current == [0, 1, 2, 3, 4, 5]
    assert change.added == [3, 4, 5]
    assert change.removed == []


@pytest.mark.asyncio
async def test_detector_reports_removed_partitions() -> None:
    """Partitions removed from the broker are reported as removed."""
    changes: list[PartitionChange] = []
    discovered_state = {"orders": [0, 1, 2, 3, 4, 5]}

    async def fake_discover(
        *, bootstrap_servers, topics, security_kwargs=None, timeout_seconds=10.0
    ) -> dict[str, list[int]]:
        return dict(discovered_state)

    detector = _make_detector(
        topic_partitions={"orders": [0, 1, 2, 3, 4, 5]},
        on_change=lambda batch: changes.extend(batch),
    )
    with patch(
        "db_monitor.consumer.partition_monitor.discover_topic_partitions",
        new=fake_discover,
    ):
        await detector.start()
        await asyncio.sleep(0.15)  # first poll: no change
        # Simulate broker losing partitions 3,4,5.
        discovered_state["orders"] = [0, 1, 2]
        await asyncio.sleep(0.25)  # second poll: change detected
        await detector.stop()

    assert len(changes) == 1
    change = changes[0]
    assert change.added == []
    assert change.removed == [3, 4, 5]
    assert change.current == [0, 1, 2]


@pytest.mark.asyncio
async def test_detector_updates_state_after_change() -> None:
    """After reporting a change, the detector does not re-report it."""
    changes: list[PartitionChange] = []
    discovered_state = {"orders": [0, 1, 2]}

    async def fake_discover(
        *, bootstrap_servers, topics, security_kwargs=None, timeout_seconds=10.0
    ) -> dict[str, list[int]]:
        return dict(discovered_state)

    detector = _make_detector(on_change=lambda batch: changes.extend(batch))
    with patch(
        "db_monitor.consumer.partition_monitor.discover_topic_partitions",
        new=fake_discover,
    ):
        await detector.start()
        await asyncio.sleep(0.15)  # no change
        discovered_state["orders"] = [0, 1, 2, 3]
        await asyncio.sleep(0.25)  # change: partition 3 added
        # Same state again — should not re-report.
        await asyncio.sleep(0.25)
        await detector.stop()

    assert len(changes) == 1
    assert changes[0].added == [3]


@pytest.mark.asyncio
async def test_detector_multiple_topics() -> None:
    """Changes on one topic are reported independently of others."""
    changes: list[PartitionChange] = []
    discovered_state = {"orders": [0, 1], "customers": [0]}

    async def fake_discover(
        *, bootstrap_servers, topics, security_kwargs=None, timeout_seconds=10.0
    ) -> dict[str, list[int]]:
        return dict(discovered_state)

    detector = _make_detector(
        topic_partitions={"orders": [0, 1], "customers": [0]},
        on_change=lambda batch: changes.extend(batch),
    )
    with patch(
        "db_monitor.consumer.partition_monitor.discover_topic_partitions",
        new=fake_discover,
    ):
        await detector.start()
        await asyncio.sleep(0.15)  # no change
        discovered_state["customers"] = [0, 1, 2]  # only customers changes
        await asyncio.sleep(0.25)
        await detector.stop()

    assert len(changes) == 1
    assert changes[0].topic == "customers"
    assert changes[0].added == [1, 2]


@pytest.mark.asyncio
async def test_detector_start_stop_idempotent() -> None:
    """start()/stop() can be called multiple times safely."""
    detector = _make_detector()
    await detector.start()
    assert detector.is_running is True
    await detector.start()  # no-op: already running
    assert detector.is_running is True
    await detector.stop()
    assert detector.is_running is False
    await detector.stop()  # no-op: already stopped
    assert detector.is_running is False


@pytest.mark.asyncio
async def test_detector_poll_interval_default() -> None:
    """DEFAULT_POLL_INTERVAL_SECONDS is a positive number."""
    assert DEFAULT_POLL_INTERVAL_SECONDS > 0


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main([__file__, "-v"]))
