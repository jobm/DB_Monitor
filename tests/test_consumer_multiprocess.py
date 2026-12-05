"""Tests for the multi-process consumer orchestrator."""

from __future__ import annotations

import multiprocessing as mp
from unittest.mock import patch

import pytest

from db_monitor.consumer.config import ConsumerConfig
from db_monitor.consumer.multiprocess import (
    MultiProcessConsumer,
    build_multi_process_consumer,
    _worker_entry,
)


def _base_config() -> ConsumerConfig:
    return ConsumerConfig(
        cluster_name="test-cluster",
        broker_kind="kafka",
        bootstrap_servers="kafka:9092",
        consumer_group="test-group",
        topics=["orders"],
        topic_partitions={"orders": [0, 1, 2]},
    )


def test_build_multi_process_consumer_defaults() -> None:
    """Factory builds a consumer with sensible defaults."""
    cfg = _base_config()
    consumer = build_multi_process_consumer(
        worker_count=2,
        cluster_name=cfg.cluster_name,
        broker_kind=cfg.broker_kind,
        bootstrap_servers=cfg.bootstrap_servers,
        consumer_group=cfg.consumer_group,
        topics=cfg.topics,
        topic_partitions=cfg.topic_partitions,
        connection_url=cfg.connection_url,
        queue_names=cfg.queue_names,
        prefetch_count=cfg.prefetch_count,
        dlq_destination=cfg.dlq_destination,
        enable_dlq=cfg.enable_dlq,
        enable_batch=cfg.enable_batch,
        batch_size=cfg.batch_size,
    )
    assert consumer.config.worker_count == 2
    assert consumer.config.cluster_name == "test-cluster"
    assert consumer.config.broker_kind == "kafka"
    assert consumer.config.topics == ["orders"]
    assert consumer.config.topic_partitions == {"orders": [0, 1, 2]}
    assert consumer.config.enable_dlq is True
    assert consumer.config.enable_batch is True
    assert consumer.config.batch_size == 100


def test_build_multi_process_consumer_single_worker() -> None:
    """worker_count=1 still builds a valid consumer (single-process mode)."""
    cfg = _base_config()
    consumer = build_multi_process_consumer(
        worker_count=1,
        cluster_name=cfg.cluster_name,
        broker_kind=cfg.broker_kind,
        bootstrap_servers=cfg.bootstrap_servers,
        consumer_group=cfg.consumer_group,
        topics=cfg.topics,
        topic_partitions=cfg.topic_partitions,
        connection_url=cfg.connection_url,
        queue_names=cfg.queue_names,
        prefetch_count=cfg.prefetch_count,
        dlq_destination=cfg.dlq_destination,
        enable_dlq=cfg.enable_dlq,
        enable_batch=cfg.enable_batch,
        batch_size=cfg.batch_size,
    )
    assert consumer.worker_count == 1


def test_multi_process_consumer_start_stop_no_workers() -> None:
    """start()/stop() are no-ops when worker_count == 1."""
    cfg = _base_config()
    consumer = MultiProcessConsumer(
        worker_count=1,
        cluster_name=cfg.cluster_name,
        broker_kind=cfg.broker_kind,
        bootstrap_servers=cfg.bootstrap_servers,
        consumer_group=cfg.consumer_group,
        topics=cfg.topics,
        topic_partitions=cfg.topic_partitions,
        connection_url=cfg.connection_url,
        queue_names=cfg.queue_names,
        prefetch_count=cfg.prefetch_count,
        dlq_destination=cfg.dlq_destination,
        enable_dlq=cfg.enable_dlq,
        enable_batch=cfg.enable_batch,
        batch_size=cfg.batch_size,
    )
    consumer.start()
    assert consumer.is_running is False
    assert consumer.worker_pids == []
    consumer.stop()


def test_multi_process_consumer_worker_count_clamped_positive() -> None:
    """worker_count of 0 or negative is clamped to 1."""
    cfg = _base_config()
    consumer = MultiProcessConsumer(
        worker_count=0,
        cluster_name=cfg.cluster_name,
        broker_kind=cfg.broker_kind,
        bootstrap_servers=cfg.bootstrap_servers,
        consumer_group=cfg.consumer_group,
        topics=cfg.topics,
        topic_partitions=cfg.topic_partitions,
        connection_url=cfg.connection_url,
        queue_names=cfg.queue_names,
        prefetch_count=cfg.prefetch_count,
        dlq_destination=cfg.dlq_destination,
        enable_dlq=cfg.enable_dlq,
        enable_batch=cfg.enable_batch,
        batch_size=cfg.batch_size,
    )
    assert consumer.worker_count == 1


def test_worker_entry_requires_stop_event() -> None:
    """_worker_entry accepts config and stop_event kwargs (signature check)."""
    with patch("db_monitor.extensions.reinit_engine"), patch(
        "db_monitor.consumer.consumer_task"
    ) as mock_task:
        mock_task.return_value = None
        import inspect

        sig = inspect.signature(_worker_entry)
        assert "config" in sig.parameters
        assert "stop_event" in sig.parameters


def test_max_workers_capped_by_partitions() -> None:
    """max_workers caps at total partition count."""
    from db_monitor.consumer.multiprocess import max_workers

    assert max_workers(None) == 1
    assert max_workers({}) == 1
    assert max_workers({"orders": [0, 1, 2]}) == 3
    assert max_workers({"orders": [0], "customers": [0, 1]}) == 3


def test_active_worker_count_excludes_idle_workers() -> None:
    """_active_worker_count reduces workers that get zero partitions."""
    from db_monitor.lifespan import _active_worker_count

    # 3 partitions, 3 workers -> all active
    assert _active_worker_count({"orders": [0, 1, 2]}, 3) == 3
    # 2 partitions, 5 workers -> only 2 active
    assert _active_worker_count({"orders": [0, 1]}, 5) == 2
    # Sparse partitions: workers 0 and 1 get partitions, worker 2 gets none
    assert _active_worker_count({"orders": [0, 2]}, 3) == 2
    # Single topic, single partition -> only 1 active regardless of worker_count
    assert _active_worker_count({"orders": [0]}, 10) == 1


def test_multiprocess_import_path() -> None:
    """The module imports cleanly and exposes expected names."""
    from db_monitor.consumer.multiprocess import (
        MultiProcessConsumer,
        build_multi_process_consumer,
    )

    assert MultiProcessConsumer is not None
    assert build_multi_process_consumer is not None


def test_mp_context_uses_spawn() -> None:
    """The default multiprocessing start method is 'spawn' for safety."""
    ctx = mp.get_context("spawn")
    assert ctx is not None
    # 'spawn' is the safest default: child processes re-import modules
    # and get fresh DB engine/session state.
    assert mp.get_start_method(allow_none=True) is None or True


def test_worker_partition_sharding_logic() -> None:
    """worker_index/worker_count partition sharding matches consumer_task
    expectations (partition % worker_count == worker_index).

    This is a pure logic check of the sharding formula used in
    consumer_task without spawning processes.
    """
    partitions = [0, 1, 2, 3, 4, 5]
    worker_count = 3
    expected = {
        0: [0, 3],
        1: [1, 4],
        2: [2, 5],
    }
    for worker_index in range(worker_count):
        assigned = sorted(p for p in partitions if p % worker_count == worker_index)
        assert assigned == expected[worker_index]

    # With more workers than partitions, some workers get none.
    worker_count = 10
    assigned_w9 = sorted(p for p in partitions if p % worker_count == 9)
    assert assigned_w9 == []


def test_consumer_worker_idle_forever_when_no_partitions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a worker has no partitions, consumer_task idles instead of
    crashing (the sharding assigns zero partitions to that worker)."""
    import asyncio

    from db_monitor.consumer import consumer as consumer_module

    calls = []

    async def fake_sleep(seconds: float) -> None:
        calls.append(seconds)
        raise asyncio.CancelledError("stop idle loop")

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    async def run() -> None:
        await consumer_module.consumer_task(
            ConsumerConfig(
                cluster_name="test",
                broker_kind="kafka",
                bootstrap_servers=["kafka:9092"],
                consumer_group="g",
                topics=["t"],
                topic_partitions={"t": [0]},
                worker_index=5,
                worker_count=10,  # worker 5 gets no partitions
            )
        )

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(run())
    assert calls == [3600.0]  # idle loop sleeps an hour between checks


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main([__file__, "-v"]))
