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
from datetime import datetime
from multiprocessing.context import BaseContext
from typing import Any, Callable, cast

from db_monitor.consumer.config import ConsumerConfig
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

    def start(self) -> None:
        """Spawn and start all worker processes."""
        if self.worker_count <= 1:
            logger.info(
                "Multi-process consumer: worker_count=%d, single-process "
                "mode; not spawning workers.",
                self.worker_count,
            )
            return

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
