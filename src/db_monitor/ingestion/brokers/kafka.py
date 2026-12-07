"""Kafka-backed consumer adapter and dead-letter publisher."""

from __future__ import annotations


from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from db_monitor.core.config import settings
from db_monitor.ingestion.brokers import BrokerMessage


def _security_kwargs() -> dict[str, object]:
    """Build the aiokafka security kwargs from the current settings.

    Kafka credentials live in one place (``BrokerSettings``) so the consumer
    and dead-letter producer cannot drift apart.  Fails fast with an
    actionable message instead of letting aiokafka raise a generic
    ``ValueError`` deep inside client construction.
    """
    protocol = settings.broker.kafka_security_protocol
    if protocol in ("SSL", "SASL_SSL") and settings.broker.kafka_ssl_context is None:
        raise ValueError(
            f"Kafka security protocol '{protocol}' requires an SSL context, "
            "but kafka_ssl_context is None. Set KAFKA_SSL_CAFILE (or "
            "KAFKA_SSL_CAFILE_FILE) before startup."
        )

    kwargs: dict[str, object] = {
        "security_protocol": protocol,
        "ssl_context": settings.broker.kafka_ssl_context,
    }

    # Explicitly handle PLAINTEXT - no SASL, no SSL
    if protocol == "PLAINTEXT":
        kwargs.pop("ssl_context", None)
        return kwargs

    if protocol.startswith("SASL"):
        username = settings.broker.kafka_sasl_username
        password = settings.broker.kafka_sasl_password
        if not username or not password:
            raise ValueError(
                f"Kafka security protocol '{protocol}' requires SASL "
                "credentials, but KAFKA_SASL_USERNAME and/or "
                "KAFKA_SASL_PASSWORD are unset. Set both (or the _FILE "
                "variants) before startup."
            )
        kwargs.update(
            {
                "sasl_mechanism": settings.broker.kafka_sasl_mechanism,
                "sasl_plain_username": username,
                "sasl_plain_password": password,
            }
        )
    elif protocol in ("SSL", "SASL_SSL"):
        # SSL/TLS without SASL - ensure SSL context is present
        if settings.broker.kafka_ssl_context is None:
            raise ValueError(
                f"Kafka security protocol '{protocol}' requires an SSL context, "
                "but kafka_ssl_context is None. Set KAFKA_SSL_CAFILE (or "
                "KAFKA_SSL_CAFILE_FILE) before startup."
            )

    return kwargs


class KafkaConsumerAdapter:
    """Kafka-backed message consumer adapter."""

    def __init__(
        self,
        *,
        bootstrap_servers: str | list[str],
        consumer_group: str,
        topics: list[str],
        topic_partitions: dict[str, list[int]] | None,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._consumer_group = consumer_group
        self._topics = list(topics)
        self._topic_partitions = topic_partitions
        self._consumer: AIOKafkaConsumer | None = None
        # Manual partition assignment (topic_partitions provided) does not
        # use a consumer group, so commit() is not available.
        self._use_group: bool = topic_partitions is None

    async def start(self) -> None:
        consumer_kwargs = {
            "bootstrap_servers": self._bootstrap_servers,
            "auto_offset_reset": "earliest",
            "enable_auto_commit": False,
            **_security_kwargs(),
        }
        if self._topic_partitions is None:
            # Topic-based subscription requires group coordination.
            consumer_kwargs["group_id"] = self._consumer_group
            self._consumer = AIOKafkaConsumer(*self._topics, **consumer_kwargs)
        else:
            # Manual partition assignment via assign() does not need a
            # group coordinator — setting group_id would force start() to
            # JOIN the coordinator first and fail with
            # GroupCoordinatorNotAvailableError when it is unavailable.
            self._consumer = AIOKafkaConsumer(**consumer_kwargs)

        await self._consumer.start()
        if self._topic_partitions is not None:
            assignments = [
                TopicPartition(topic_name, partition)
                for topic_name, partitions in self._topic_partitions.items()
                for partition in partitions
            ]
            self._consumer.assign(assignments)

    async def ack_batch(self, messages: list[BrokerMessage]) -> None:
        """Acknowledge one processed batch of broker messages.

        With manual partition assignment (no consumer group), offset commits
        are not supported by aiokafka; the caller tracks progress via
        checkpoints instead.  In group-based mode we commit offsets normally.
        """
        del messages
        if self._consumer is not None and self._use_group:
            await self._consumer.commit()

    async def stop(self) -> None:
        if self._consumer is not None:
            await self._consumer.stop()

    async def lag_snapshot(self) -> dict[tuple[str, int], int]:
        """Return broker-side lag for every assigned partition.

        The per-message ``highwater`` cache only reflects the fetch that
        delivered that message, so summing it under-reports a deep backlog by
        an order of magnitude.  Asking the broker for end offsets gives the
        real current lag.
        """
        if self._consumer is None:
            return {}
        assignments = self._consumer.assignment()
        if not assignments:
            return {}
        end_offsets = await self._consumer.end_offsets(assignments)
        snapshot: dict[tuple[str, int], int] = {}
        for topic_partition in assignments:
            end_offset = end_offsets.get(topic_partition)
            if end_offset is None:
                continue
            position = await self._consumer.position(topic_partition)
            if position is None or position < 0:
                continue
            snapshot[(topic_partition.topic, topic_partition.partition)] = max(
                end_offset - position,
                0,
            )
        return snapshot

    def __aiter__(self):
        return self._iterate_messages()

    async def _iterate_messages(self):
        assert self._consumer is not None
        # Manual partition assignment (no consumer group) does not support
        # commit(); use a no-op ack callback so workers don't hit
        # IllegalOperation: Requires group_id. Checkpoints track progress
        # instead of broker offset commits.
        if self._use_group:
            ack_callback = self._consumer.commit
        else:
            async def _noop_ack() -> None:
                return None
            ack_callback = _noop_ack

        async for raw_message in self._consumer:
            topic_partition = TopicPartition(
                raw_message.topic,
                raw_message.partition,
            )
            highwater = self._consumer.highwater(topic_partition)
            lag = None
            if highwater is not None:
                lag = max(highwater - raw_message.offset - 1, 0)
            yield BrokerMessage(
                destination=raw_message.topic,
                partition=raw_message.partition,
                offset=raw_message.offset,
                value=raw_message.value,
                lag=lag,
                ack_callback=ack_callback,
                nack_callback=None,
            )


class KafkaDeadLetterPublisher:
    """Kafka-backed DLQ publisher."""

    def __init__(
        self,
        *,
        bootstrap_servers: str | list[str],
        dlq_destination: str,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._dlq_destination = dlq_destination
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            **_security_kwargs(),
        )
        await self._producer.start()

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()

    async def publish_dead_letter(
        self,
        *,
        raw_payload: str,
        source_destination: str | None,
        source_partition: int | None,
        source_offset: int | None,
        error: str,
        dlq_record_id: int,
    ) -> None:
        assert self._producer is not None
        await self._producer.send_and_wait(
            self._dlq_destination,
            value=raw_payload.encode(),
            key=None,
            headers=[
                ("error", error.encode()),
                (
                    "source-topic",
                    (source_destination or "").encode(),
                ),
                (
                    "source-partition",
                    str(source_partition).encode(),
                ),
                (
                    "source-offset",
                    str(source_offset).encode(),
                ),
                ("dlq-record-id", str(dlq_record_id).encode()),
            ],
        )
