"""Consumer configuration dataclass to replace the sprawling kwargs."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class ConsumerConfig:
    """Configuration for a single consumer task.

    Replaces the 16-parameter ``consumer_task`` signature with a single
    config object, keeping call sites readable and making future options
    additive without growing the function signature.
    """

    cluster_name: str = "default"
    broker_kind: str = "kafka"
    bootstrap_servers: str | list[str] | None = None
    consumer_group: str | None = None
    topics: list[str] | None = None
    topic_partitions: dict[str, list[int]] | None = None
    connection_url: str | None = None
    queue_names: list[str] | None = None
    prefetch_count: int = 100
    dlq_destination: str = "db-monitor-dlq"
    enable_dlq: bool = True
    enable_batch: bool = True
    batch_size: int = 100
    worker_index: int = 0
    worker_count: int = 1

    @property
    def is_multi_process(self) -> bool:
        """Return True when this config spans multiple worker processes."""
        return self.worker_count > 1

    @property
    def is_idle_worker(self) -> bool:
        """Return True when this worker gets no partitions via sharding."""
        if self.topic_partitions is None:
            return False
        return not any(
            p % self.worker_count == self.worker_index
            for partitions in self.topic_partitions.values()
            for p in partitions
        )


def build_consumer_config(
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
    dlq_destination: str = "db-monitor-dlq",
    enable_dlq: bool = True,
    enable_batch: bool = True,
    batch_size: int = 100,
    worker_index: int = 0,
    worker_count: int = 1,
) -> ConsumerConfig:
    """Build a ``ConsumerConfig`` from keyword arguments.

    Convenience wrapper so existing call sites can migrate incrementally.
    """
    return ConsumerConfig(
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
