"""Partition change detection for manually-assigned Kafka consumers.

When ``topic_partitions`` is explicitly configured, consumers use manual
``assign()`` without a consumer group, so Kafka never rebalances
automatically if partitions are added to or removed from a topic.  New
partitions are never consumed and removed partitions are never
relinquished.

This module polls broker topic metadata and reports when the partition
set for a configured topic changes.  The caller decides how to react
(typically: stop workers, rediscover partitions, restart with the new
assignment).  Checkpoint idempotency on
``(kafka_topic, kafka_partition, kafka_offset, capture_time)`` makes
reprocessing after a rebalance safe, so a brief double-consume window
during restart is acceptable.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass

from aiokafka import AIOKafkaConsumer
from db_monitor.core.config import settings

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECONDS = 60.0


@dataclass(frozen=True)
class PartitionChange:
    """A detected partition-set change for one topic."""

    topic: str
    previous: list[int]
    current: list[int]
    added: list[int]
    removed: list[int]


def build_security_kwargs() -> dict[str, object]:
    """Build Kafka security kwargs from the current settings.

    Mirrors the security configuration used by ``KafkaConsumerAdapter`` so
    partition discovery can reach brokers that require SASL/SSL.
    """
    protocol = settings.broker.kafka_security_protocol
    kwargs: dict[str, object] = {
        "security_protocol": protocol,
        "ssl_context": settings.broker.kafka_ssl_context,
    }
    if protocol == "PLAINTEXT":
        kwargs.pop("ssl_context", None)
        return kwargs
    if protocol.startswith("SASL"):
        kwargs.update(
            {
                "sasl_mechanism": settings.broker.kafka_sasl_mechanism,
                "sasl_plain_username": settings.broker.kafka_sasl_username,
                "sasl_plain_password": settings.broker.kafka_sasl_password,
            }
        )
    return kwargs


async def discover_topic_partitions(
    *,
    bootstrap_servers: str | list[str],
    topics: list[str],
    security_kwargs: dict[str, object] | None = None,
    timeout_seconds: float = 10.0,
) -> dict[str, list[int]]:
    """Query the broker for the current partition list of each topic.

    Returns a mapping of topic -> sorted partition numbers.  Topics that
    do not exist on the broker are omitted.
    """
    security_kwargs = security_kwargs or build_security_kwargs()
    consumer = AIOKafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        request_timeout_ms=int(timeout_seconds * 1000),
        session_timeout_ms=30000,
        heartbeat_interval_ms=10000,
        **security_kwargs,
    )
    await consumer.start()
    try:
        metadata = await consumer.topics()
        result: dict[str, list[int]] = {}
        for topic in topics:
            topic_meta = metadata.get(topic)
            if topic_meta is None:
                continue
            partitions = sorted(p.partition for p in topic_meta.partitions)
            result[topic] = partitions
        return result
    finally:
        await consumer.stop()


class PartitionChangeDetector:
    """Periodically polls broker metadata and reports partition changes.

    On each poll, the current partition set is compared against the
    last-known set.  When a difference is detected, the ``on_change``
    callback is invoked with a list of :class:`PartitionChange` records
    and the internal state is updated to the current set.

    The detector never modifies consumer state itself; it only detects
    and reports changes.  This keeps it simple to test and reason about.
    """

    def __init__(
        self,
        *,
        bootstrap_servers: str | list[str],
        topic_partitions: dict[str, list[int]],
        poll_interval_seconds: float = DEFAULT_POLL_INTERVAL_SECONDS,
        security_kwargs: dict[str, object] | None = None,
        on_change: Callable[[list[PartitionChange]], object] | None = None,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._topic_partitions = dict(topic_partitions)
        self._poll_interval = poll_interval_seconds
        self._security_kwargs = security_kwargs
        self._on_change = on_change
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    @property
    def is_running(self) -> bool:
        """Return True if the detector task is currently running."""
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        """Start the periodic partition-change detection loop."""
        if self.is_running:
            return
        self._stop.clear()
        self._task = asyncio.create_task(
            self._run(), name="partition-change-detector"
        )

    async def stop(self) -> None:
        """Signal the detector to stop and wait for it to exit."""
        self._stop.set()
        if self._task is not None:
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _run(self) -> None:
        """Main detection loop: poll, compare, report, repeat."""
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self._poll_interval
                )
                return  # stop was requested
            except asyncio.TimeoutError:
                pass  # normal poll tick
            try:
                await self._check_once()
            except Exception as exc:
                logger.warning("Partition change detection failed: %s", exc)

    async def _check_once(self) -> None:
        """Compare broker-reported partitions against the last-known set."""
        topics = list(self._topic_partitions.keys())
        current = await discover_topic_partitions(
            bootstrap_servers=self._bootstrap_servers,
            topics=topics,
            security_kwargs=self._security_kwargs,
        )

        changes: list[PartitionChange] = []
        for topic, previous in self._topic_partitions.items():
            current_parts = current.get(topic, [])
            if current_parts == list(previous):
                continue
            added = sorted(set(current_parts) - set(previous))
            removed = sorted(set(previous) - set(current_parts))
            changes.append(
                PartitionChange(
                    topic=topic,
                    previous=list(previous),
                    current=list(current_parts),
                    added=added,
                    removed=removed,
                )
            )
            # Update known state so we do not re-report the same change.
            self._topic_partitions[topic] = list(current_parts)

        if changes and self._on_change is not None:
            try:
                if asyncio.iscoroutinefunction(self._on_change):
                    await self._on_change(changes)
                else:
                    self._on_change(changes)
            except Exception as exc:
                logger.exception("Partition change callback failed: %s", exc)
