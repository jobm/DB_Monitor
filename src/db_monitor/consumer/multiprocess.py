"""Multi-process consumer orchestration for Kafka partition sharding.

Spawns N worker processes, each running its own asyncio event loop that
executes ``consumer_task`` with a disjoint subset of Kafka partitions
(``partition % worker_count == worker_index``).  Each child process
re-initializes its own DB engine/session factory so asyncpg connection
pools are not shared across processes.

This is an alternative to scaling consumer replicas via Kubernetes
(ADR-007).  Within a single pod, ``CONSUMER_WORKERS=N`` spins up N
processes that split the topic partitions among themselves, giving
N-way consumption parallelism without deploying additional pods.
"""

from __future__ import annotations

import asyncio
import json
import logging
import multiprocessing as mp
import os
import signal
import sys
import threading
from datetime import datetime
from multiprocessing.context import BaseContext
from typing import Any, Callable, cast

from db_monitor.consumer.config import ConsumerConfig
from db_monitor.consumer.partition_monitor import PartitionChange
from db_monitor.core.config import settings
from db_monitor.extensions import reinit_engine

logger = logging.getLogger(__name__)

# Default worker process entry point name used by ``mp.get_context``.
_DEFAULT_START_METHOD = "spawn"

# Sentinel used by the parent to tell a worker to stop gracefully.
_STOP_SENTINEL = "__db_monitor_stop__"


def max_workers(topic_partitions: dict[str, list[int]] | None) -> int:
    """Return the cap for consumer workers based on total partition count."""
    if not topic_partitions:
        return 1
    total_partitions = sum(len(parts) for parts in topic_partitions.values())
    return max(1, total_partitions)


def _worker_entry(
    *,
    config: ConsumerConfig,
    stop_event: mp.synchronize.Event,
) -> None:
    """Entry point executed by each spawned worker process.

    Re-initializes the DB engine for this process, then runs
    ``consumer_task`` until ``stop_event`` is set or the loop exits.
    """
    # Configure logging in the worker process (spawn children do not inherit
    # the parent's ``logging.basicConfig`` from main.py, so INFO-level
    # phase instrumentation would otherwise be suppressed).
    _worker_handler = logging.StreamHandler(sys.stdout)
    _worker_handler.setFormatter(
        logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s %(message)s"
        )
    )
    logging.basicConfig(level=logging.INFO, handlers=[_worker_handler])

    async def _run() -> None:
        # Re-init DB engine so this process owns its connection pool.
        try:
            await reinit_engine()
        except Exception as exc:
            logger.exception(
                "Worker %d/%d: failed to re-init DB engine: %s",
                config.worker_index,
                config.worker_count,
                exc,
            )
            return
        # Import here so the child process gets a fresh module namespace.
        from db_monitor.consumer import consumer_task  # noqa: PLC0415

        loop = asyncio.get_running_loop()
        stop_requested = False

        def _signal_handler() -> None:
            nonlocal stop_requested
            stop_requested = True

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _signal_handler)
            except (NotImplementedError, OSError):
                # Signal handlers not supported on this platform.
                pass

        try:
            await consumer_task(config=config)
        except asyncio.CancelledError:
            logger.info(
                "Worker %d/%d: consumer task cancelled",
                config.worker_index,
                config.worker_count,
            )
        finally:
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    loop.remove_signal_handler(sig)
                except (NotImplementedError, OSError):
                    pass

    asyncio.run(_run())


class MultiProcessConsumer:
    """Manages a pool of consumer worker processes.

    Spawns ``worker_count`` processes, each consuming a disjoint subset
    of the configured topic partitions.  Provides ``start()`` and
    ``stop()`` for lifecycle management tied to the application lifespan.
    """

    def __init__(
        self,
        *,
        worker_count: int,
        cluster_name: str,
        broker_kind: str,
        bootstrap_servers: str | list[str],
        consumer_group: str,
        topics: list[str],
        topic_partitions: dict[str, list[int]] | None,
        connection_url: str | None = None,
        queue_names: list[str] | None = None,
        prefetch_count: int = 100,
        dlq_destination: str = "db-monitor-dlq",
        enable_dlq: bool = True,
        enable_batch: bool = True,
        batch_size: int = 100,
    ) -> None:
        self.config = ConsumerConfig(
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
            worker_count=max(1, worker_count),
        )
        self.worker_count = self.config.worker_count
        self.cluster_name = cluster_name

        self._processes: list[mp.process.BaseProcess] = []
        self._stop_events: list[mp.synchronize.Event] = []
        self._ctx: BaseContext = mp.get_context(_DEFAULT_START_METHOD)

        # Partition-change monitor lifecycle (background thread).
        self._monitor_thread: threading.Thread | None = None
        self._monitor_stop = threading.Event()

    def start(self) -> None:
        """Spawn workers and start the partition-change monitor.

        When ``worker_count <= 1`` this is single-process mode: no workers
        are spawned and no monitor is started.  Otherwise workers are
        spawned with the current partition assignment and a background
        thread begins polling for partition changes so that workers can be
        rebalanced when topics gain or lose partitions.
        """
        if self.worker_count <= 1:
            logger.info(
                "Multi-process consumer: worker_count=%d, single-process "
                "mode; not spawning workers.",
                self.worker_count,
            )
            return

        self._spawn_workers()
        self._start_monitor()

    def _spawn_workers(self) -> None:
        """Spawn worker processes for each worker index.

        Each worker receives the current ``topic_partitions`` assignment
        and shards it internally via ``consumer_task`` (``partition %
        worker_count == worker_index``).
        """
        logger.info(
            "Spawning %d consumer worker processes for cluster '%s'",
            self.worker_count,
            self.cluster_name,
        )

        for worker_index in range(self.worker_count):
            stop_event = self._ctx.Event()
            worker_config = ConsumerConfig(
                cluster_name=self.config.cluster_name,
                broker_kind=self.config.broker_kind,
                bootstrap_servers=self.config.bootstrap_servers,
                consumer_group=self.config.consumer_group,
                topics=self.config.topics,
                topic_partitions=self.config.topic_partitions,
                connection_url=self.config.connection_url,
                queue_names=self.config.queue_names,
                prefetch_count=self.config.prefetch_count,
                dlq_destination=self.config.dlq_destination,
                enable_dlq=self.config.enable_dlq,
                enable_batch=self.config.enable_batch,
                batch_size=self.config.batch_size,
                worker_index=worker_index,
                worker_count=self.worker_count,
            )
            process = cast(Any, self._ctx).Process(
                target=_worker_entry,
                kwargs={
                    "config": worker_config,
                    "stop_event": stop_event,
                },
                name=f"db-monitor-consumer-{self.cluster_name}-w{worker_index}",
                daemon=True,
            )
            process.start()
            self._processes.append(process)
            self._stop_events.append(stop_event)

    def stop(self, timeout: float = 30.0) -> None:
        """Stop the partition monitor and all worker processes."""
        self._stop_monitor()
        self._stop_workers(timeout=timeout)

    def _stop_workers(self, timeout: float = 30.0) -> None:
        """Signal all workers to stop and wait for them to exit."""
        if not self._processes:
            return

        logger.info(
            "Stopping %d consumer worker processes for cluster '%s'",
            len(self._processes),
            self.cluster_name,
        )

        # Signal each worker to stop.
        for stop_event in self._stop_events:
            stop_event.set()

        # Wait for processes to exit.
        remaining = list(self._processes)
        import time

        deadline = time.monotonic() + timeout
        while remaining:
            now = time.monotonic()
            if now >= deadline:
                break
            for proc in list(remaining):
                if not proc.is_alive():
                    remaining.remove(proc)
            if remaining:
                time.sleep(0.2)

        # Terminate any that are still alive.
        for proc in remaining:
            if proc.is_alive():
                logger.warning(
                    "Consumer worker %s did not exit; terminating",
                    proc.name,
                )
                proc.terminate()
                proc.join(timeout=5.0)

        self._processes.clear()
        self._stop_events.clear()

    # ------------------------------------------------------------------
    # Partition-change monitor
    # ------------------------------------------------------------------

    def _start_monitor(self) -> None:
        """Start the partition-change detection loop in a background thread.

        Only started when explicit ``topic_partitions`` are configured;
        topic-based subscription (no ``topic_partitions``) relies on Kafka
        consumer-group rebalancing instead.
        """
        if not self.config.topic_partitions:
            return
        self._monitor_stop.clear()
        self._monitor_thread = threading.Thread(
            target=self._run_monitor,
            daemon=True,
            name=f"db-monitor-partition-monitor-{self.cluster_name}",
        )
        self._monitor_thread.start()

    def _stop_monitor(self) -> None:
        """Signal the monitor thread to stop and wait for it to exit."""
        self._monitor_stop.set()
        if self._monitor_thread is not None:
            self._monitor_thread.join(timeout=10.0)
            self._monitor_thread = None

    def _run_monitor(self) -> None:
        """Entry point for the monitor background thread.

        Runs the async partition-change detector in this thread's event
        loop until ``_monitor_stop`` is set.
        """
        asyncio.run(self._monitor_async())

    async def _monitor_async(self) -> None:
        """Run the partition-change detector until stopped.

        The detector polls broker metadata on an interval and invokes
        ``_on_partition_change`` whenever the partition set differs from
        the last-known assignment.
        """
        from db_monitor.consumer.partition_monitor import (
            PartitionChangeDetector,
        )

        detector = PartitionChangeDetector(
            bootstrap_servers=self.config.bootstrap_servers or [],
            topic_partitions=dict(self.config.topic_partitions or {}),
            security_kwargs=self._build_security_kwargs(),
            on_change=self._on_partition_change,
        )
        await detector.start()
        try:
            while not self._monitor_stop.is_set():
                await asyncio.sleep(1.0)
        finally:
            await detector.stop()

    async def _on_partition_change(
        self, changes: list[PartitionChange]
    ) -> None:
        """Callback invoked by the detector when partitions change.

        Runs in the monitor thread's asyncio event loop.  Stops the
        current workers, rediscover partitions from the broker, and
        restarts workers with the new assignment.
        """
        logger.warning(
            "Partition change detected; rebalancing consumer workers: %s",
            changes,
        )
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._stop_workers)
        await self._rebalance_workers_async()

    async def _rebalance_workers_async(self) -> None:
        """Rediscover partitions and restart workers (async context)."""
        from db_monitor.consumer.partition_monitor import (
            discover_topic_partitions,
        )
        from db_monitor.lifespan import _active_worker_count

        new_partitions = await discover_topic_partitions(
            bootstrap_servers=self.config.bootstrap_servers or [],
            topics=list(self.config.topics or []),
            security_kwargs=self._build_security_kwargs(),
        )

        if not new_partitions:
            logger.warning(
                "Partition rebalance: no topics found on broker; "
                "workers remain stopped",
            )
            return

        # Update config with the discovered partition assignment.
        self.config.topic_partitions = new_partitions

        # Recalculate how many workers can actually do work.
        new_worker_count = max(
            1, min(self.worker_count, max_workers(new_partitions))
        )
        new_worker_count = _active_worker_count(new_partitions, new_worker_count)
        self.worker_count = new_worker_count

        # Spawn new workers with the new assignment (sync multiprocessing
        # calls offloaded to the executor so the event loop is not blocked).
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._spawn_workers)

        logger.info(
            "Partition rebalance complete: %d workers for %d topics",
            self.worker_count,
            len(new_partitions),
        )

    def _build_security_kwargs(self) -> dict[str, object]:
        """Build Kafka security kwargs for partition discovery.

        Delegates to the shared builder in ``partition_monitor`` so the
        consumer and discovery client use identical security settings.
        """
        from db_monitor.consumer.partition_monitor import build_security_kwargs

        return build_security_kwargs()

    @property
    def is_running(self) -> bool:
        """Return True if at least one worker process is alive."""
        return any(proc.is_alive() for proc in self._processes)

    @property
    def worker_pids(self) -> list[int | None]:
        """Return the PIDs of all spawned worker processes."""
        return [proc.pid for proc in self._processes]


def build_multi_process_consumer(
    *,
    worker_count: int,
    cluster_name: str,
    broker_kind: str,
    bootstrap_servers: str | list[str],
    consumer_group: str,
    topics: list[str],
    topic_partitions: dict[str, list[int]] | None,
    connection_url: str | None = None,
    queue_names: list[str] | None = None,
    prefetch_count: int = 100,
    dlq_destination: str = "db-monitor-dlq",
    enable_dlq: bool = True,
    enable_batch: bool = True,
    batch_size: int = 100,
) -> MultiProcessConsumer:
    """Factory that builds a ``MultiProcessConsumer`` from cluster config."""
    return MultiProcessConsumer(
        worker_count=worker_count,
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
    )
