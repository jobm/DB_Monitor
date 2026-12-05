"""Consumer entry-point task that orchestrates connection, message loop, and shutdown."""

from __future__ import annotations

import asyncio
import logging
import time

from db_monitor.core.config import settings
from db_monitor.consumer.config import ConsumerConfig
from db_monitor.ingestion.brokers import (
    DeadLetterPublisher,
    build_dead_letter_publisher,
)
from db_monitor.ingestion.dlq import DLQ_TOPIC
from db_monitor.ingestion.recovery import refresh_dead_letter_backlog_metric
from db_monitor.ingestion.runtime_state import (
    CircuitBreaker,
    _get_circuit_breaker,
    _get_consumer_runtime,
    _refresh_runtime_lag,
    cluster_circuit_breakers,
    consumer_runtime,
    consumer_runtimes,
    get_consumer_health as runtime_get_consumer_health,
)
from db_monitor.metrics import dlq_records_pending
from db_monitor.consumer.connection import (
    DEFAULT_TOPICS,
    _connect_consumer,
    _init_runtime_state,
    _resolve_destinations,
    _start_dlq_publisher,
)
from db_monitor.consumer.loop import _message_loop

logger = logging.getLogger(__name__)

# Runtime objects are re-exported for backwards-compatible test/admin access.
__all__ = [
    "CircuitBreaker",
    "cluster_circuit_breakers",
    "consumer_runtime",
    "consumer_runtimes",
    "consumer_task",
    "dlq_records_pending",
    "get_consumer_health",
]

RECONNECT_INITIAL_DELAY_SECONDS = 1.0
RECONNECT_MAX_DELAY_SECONDS = 60.0
RECONNECT_RESET_AFTER_SECONDS = 60.0
LAG_REFRESH_INTERVAL_SECONDS = 5.0


def get_consumer_health() -> dict[str, object]:
    """Expose aggregate consumer health for API and readiness checks."""
    return runtime_get_consumer_health()


def _reconnect_delay(attempt: int) -> float:
    """Return bounded exponential backoff for consumer reconnects."""
    exponent = min(max(attempt - 1, 0), 6)
    return float(
        min(
            RECONNECT_INITIAL_DELAY_SECONDS * (2**exponent),
            RECONNECT_MAX_DELAY_SECONDS,
        )
    )


async def _refresh_consumer_lag(
    consumer: object,
    runtime: dict[str, object],
    cluster_name: str,
) -> None:
    """Refresh broker-side lag on a fixed interval."""
    lag_snapshot = getattr(consumer, "lag_snapshot", None)
    if lag_snapshot is None:
        return
    while True:
        try:
            snapshot = await lag_snapshot()
            _refresh_runtime_lag(runtime, cluster_name, snapshot)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "Lag refresh failed for cluster %s: %s", cluster_name, exc
            )
        await asyncio.sleep(LAG_REFRESH_INTERVAL_SECONDS)


async def consumer_task(
    config: ConsumerConfig | None = None,
    *,
    cluster_name: str = "default",
    broker_kind: str = "kafka",
    bootstrap_servers: str | list[str] | None = None,
    consumer_group: str | None = None,
    topics: list[str] | None = None,
    topic_partitions: dict[str, list[int]] | None = None,
    connection_url: str | None = None,
    queue_names: list[str] | None = None,
    prefetch_count: int = 100,
    dlq_destination: str = DLQ_TOPIC,
    enable_dlq: bool = True,
    enable_batch: bool = True,
    batch_size: int = 100,
    worker_index: int = 0,
    worker_count: int = 1,
):
    """Consume messages from the configured broker with resilience features.

    Features:
    - Multi-destination subscription
    - Manual ack/commit
    - Exponential backoff retry
    - Dead-letter queue
    - Circuit breaker
    - Batch processing
    - Multi-process partition sharding (worker_index/worker_count)

    When ``worker_count > 1`` and ``topic_partitions`` is provided, this
    worker claims only the partitions where ``partition % worker_count ==
    worker_index``. Workers in the same consumer group each own a disjoint
    subset, so no two workers process the same partition.

    Pass a ``ConsumerConfig`` as the first positional argument to use the
    config-object form; keyword arguments are still supported for
    backwards compatibility during the migration window.
    """
    if config is None:
        config = ConsumerConfig(
            cluster_name=cluster_name,
            broker_kind=broker_kind,
            bootstrap_servers=bootstrap_servers,
            consumer_group=consumer_group,
            topics=topics,
            topic_partitions=topic_partitions,
            connection_url=connection_url,
            queue_names=queue_names,
            prefetch_count=prefetch_count,
            dlq_destination=dlq_destination,
            enable_dlq=enable_dlq,
            enable_batch=enable_batch,
            batch_size=batch_size,
            worker_index=worker_index,
            worker_count=worker_count,
        )

    runtime = _get_consumer_runtime(config.cluster_name)
    breaker = _get_circuit_breaker(config.cluster_name)
    if config.topics is None:
        config.topics = DEFAULT_TOPICS
    if config.queue_names is None:
        config.queue_names = []

    # Multi-process partition sharding: each worker claims a disjoint
    # subset of the configured partitions via explicit assignment.
    if config.worker_count > 1 and config.topic_partitions is not None:
        sharded_partitions: dict[str, list[int]] = {}
        for topic, partitions in config.topic_partitions.items():
            assigned = sorted(
                p for p in partitions if p % config.worker_count == config.worker_index
            )
            if assigned:
                sharded_partitions[topic] = assigned
        config.topic_partitions = sharded_partitions or None
        if config.topic_partitions is None:
            logger.warning(
                "Worker %d/%d of cluster '%s' has no partitions assigned; "
                "idling.",
                config.worker_index,
                config.worker_count,
                config.cluster_name,
            )
            runtime["running"] = True
            runtime["connected"] = True
            # Keep the task alive without consuming; shutdown is handled
            # by the lifespan manager.
            while True:
                await asyncio.sleep(3600)

    config.bootstrap_servers = (
        config.bootstrap_servers or settings.broker.kafka_broker
    )
    config.consumer_group = (
        config.consumer_group or settings.broker.kafka_consumer_group
    )
    destinations = _resolve_destinations(
        config.topics, config.topic_partitions, config.queue_names
    )

    _init_runtime_state(
        runtime, config.cluster_name, config.broker_kind, destinations
    )

    try:
        await refresh_dead_letter_backlog_metric()
    except Exception as exc:
        logger.warning(
            "Failed to refresh dead-letter backlog metric on startup for "
            "cluster %s: %s",
            config.cluster_name,
            exc,
        )

    reconnect_attempt = 0
    while True:
        consumer: object | None = None
        dlq_publisher: DeadLetterPublisher | None = None
        connected_at: float | None = None
        try:
            consumer = await _connect_consumer(
                config.cluster_name,
                config.broker_kind,
                bootstrap_servers=config.bootstrap_servers,
                consumer_group=config.consumer_group,
                topics=config.topics,
                topic_partitions=config.topic_partitions,
                connection_url=config.connection_url,
                queue_names=config.queue_names,
                prefetch_count=config.prefetch_count,
                runtime=runtime,
            )
            connected_at = time.monotonic()
            if config.enable_dlq:
                dlq_publisher = build_dead_letter_publisher(
                    broker_kind=config.broker_kind,
                    bootstrap_servers=config.bootstrap_servers,
                    connection_url=config.connection_url,
                    dlq_destination=config.dlq_destination,
                )
                await _start_dlq_publisher(dlq_publisher)

            lag_task = asyncio.create_task(
                _refresh_consumer_lag(consumer, runtime, config.cluster_name),
                name=f"consumer-lag-refresh-{config.cluster_name}",
            )
            try:
                await _message_loop(
                    consumer,  # type: ignore[arg-type]
                    cluster_name=config.cluster_name,
                    broker_kind=config.broker_kind,
                    consumer_group=config.consumer_group,
                    dlq_publisher=dlq_publisher,
                    dlq_destination=config.dlq_destination,
                    enable_dlq=config.enable_dlq,
                    enable_batch=config.enable_batch,
                    batch_size=config.batch_size,
                    runtime=runtime,
                    breaker=breaker,
                )
            finally:
                lag_task.cancel()
                await asyncio.gather(lag_task, return_exceptions=True)
            runtime["running"] = False
            runtime["connected"] = False
            runtime["reconnecting"] = False
            runtime["reconnect_attempts"] = 0
            return
        except asyncio.CancelledError:
            logger.info("Consumer task received cancellation signal (outer)")
            runtime["running"] = False
            runtime["reconnecting"] = False
            raise
        except ValueError as exc:
            # Configuration errors cannot be fixed by reconnecting; surface
            # them immediately instead of looping on 60s backoff.
            runtime["running"] = False
            runtime["connected"] = False
            runtime["reconnecting"] = False
            runtime["last_error"] = str(exc)
            logger.error(
                "Consumer cluster '%s' has a fatal configuration error: %s",
                config.cluster_name,
                exc,
            )
            raise
        except Exception as exc:
            if (
                connected_at is not None
                and time.monotonic() - connected_at
                >= RECONNECT_RESET_AFTER_SECONDS
            ):
                reconnect_attempt = 1
            else:
                reconnect_attempt += 1
            runtime["running"] = True
            runtime["connected"] = False
            runtime["reconnecting"] = True
            runtime["reconnect_attempts"] = reconnect_attempt
            runtime["last_error"] = str(exc)
            delay = _reconnect_delay(reconnect_attempt)
            logger.exception(
                "Consumer cluster '%s' failed; reconnecting in %.1fs "
                "(attempt %d)",
                config.cluster_name,
                delay,
                reconnect_attempt,
            )
            try:
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                runtime["running"] = False
                runtime["connected"] = False
                runtime["reconnecting"] = False
                raise
        finally:
            if consumer is not None:
                try:
                    await consumer.stop()  # type: ignore[union-attr,attr-defined]
                except Exception:
                    logger.warning(
                        "Failed to stop consumer '%s' cleanly",
                        config.cluster_name,
                        exc_info=True,
                    )
            if dlq_publisher is not None:
                try:
                    await dlq_publisher.stop()
                except Exception:
                    logger.warning(
                        "Failed to stop DLQ publisher for cluster '%s'",
                        config.cluster_name,
                        exc_info=True,
                    )
