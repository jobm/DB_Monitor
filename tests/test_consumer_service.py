from __future__ import annotations



import asyncio

import json

from contextlib import contextmanager

from datetime import datetime, timezone

from types import SimpleNamespace



import pytest



from db_monitor.ingestion import broadcast, dlq, event_storage, recovery

from db_monitor.consumer import batch as consumer_batch

from db_monitor.consumer.batch import core as batch_core

from db_monitor.consumer.batch import processing as batch_processing

from db_monitor.consumer import checkpoint as consumer_checkpoint

from db_monitor.consumer import consumer as consumer_mod
from db_monitor.consumer.config import ConsumerConfig

from db_monitor.consumer import loop as consumer_loop

from db_monitor.consumer import dlq as consumer_dlq

from db_monitor.core.config import settings

from db_monitor.core.models import DeadLetterEvent, Event

from db_monitor.ingestion.quota import QuotaDecision





class FakeTimerMetric:

    def __init__(self) -> None:

        self.value = 0



    def labels(self, **_kwargs):

        return self



    @contextmanager

    def time(self):

        yield



    def inc(self, amount: int = 1) -> None:

        self.value += amount



    def set(self, value: int) -> None:

        self.value = value



    def observe(self, value: float) -> None:

        self.value += value





class FakeTransaction:

    async def __aenter__(self):

        return self



    async def __aexit__(self, exc_type, exc, tb):

        return None





class FakeScalarListResult:

    def __init__(self, values=None):

        self._values = values or []



    def scalars(self):

        return self



    def all(self):

        return list(self._values)





class FakeSession:

    async def __aenter__(self):

        return self



    async def __aexit__(self, exc_type, exc, tb):

        return None



    def begin(self):

        return FakeTransaction()



    async def execute(self, statement):

        del statement

        return FakeScalarListResult()





class FakeScalarIdsSession(FakeSession):

    def __init__(self, values):

        self._values = values



    async def execute(self, statement):

        del statement

        return FakeScalarListResult(self._values)





class FakeScalarOneResult:

    def __init__(self, value):

        self._value = value



    def scalar_one(self):

        return self._value





class FakeCountSession(FakeSession):

    def __init__(self, count: int):

        self._count = count



    async def execute(self, statement):

        del statement

        return FakeScalarOneResult(self._count)





class FakeConsumer:

    def __init__(self):

        self.commit_calls = 0



    async def commit(self):

        self.commit_calls += 1





class FakeAssignedConsumer:

    def __init__(self, *topics, **kwargs):

        self.topics = topics

        self.kwargs = kwargs

        self.started = False

        self.stopped = False

        self.assignments = []



    async def start(self):

        self.started = True



    def assign(self, partitions):

        self.assignments = list(partitions)



    async def stop(self):

        self.stopped = True



    def __aiter__(self):

        return self



    async def __anext__(self):

        raise StopAsyncIteration





class FakeBrokerMessage:

    def __init__(

        self,

        destination: str,

        value: str,

        *,

        partition: int = 0,

        offset: int = 0,

        lag: int | None = None,

    ) -> None:

        self.destination = destination

        self.partition = partition

        self.offset = offset

        self.value = value.encode("utf-8") if value is not None else None

        self.lag = lag

        self.acked = 0

        self.nacked = 0



    async def ack_callback(self):

        self.acked += 1



    async def nack_callback(self):

        self.nacked += 1





class FakeBrokerConsumerAdapter:

    def __init__(self, messages=None):

        self.messages = messages or []

        self.started = False

        self.stopped = False

        self.ack_batches = []



    async def start(self):

        self.started = True



    async def stop(self):

        self.stopped = True



    async def ack_batch(self, messages):

        self.ack_batches.append(list(messages))

        for message in messages:

            await message.ack_callback()



    def __aiter__(self):

        return self._iterate()



    async def _iterate(self):

        for message in self.messages:

            yield message





class FakeDeadLetterPublisher:

    def __init__(self):

        self.started = False

        self.stopped = False

        self.published = []



    async def start(self):

        self.started = True



    async def stop(self):

        self.stopped = True



    async def publish_dead_letter(self, **kwargs):

        self.published.append(kwargs)





@pytest.mark.anyio

async def test_store_event_graph_persists_changes_once(monkeypatch):

    event = Event(

        event_type="c",

        event_time=datetime.now(timezone.utc),

        user_id=None,

        service_name="orderdb",

        kafka_topic="orderdb.public.orders",

        kafka_partition=1,

        kafka_offset=22,

        event_data={"after": {"id": 1}},

        raw_payload="{}",

        operation="INSERT",

    )

    captured: dict[str, object] = {}



    async def fake_process_schema(event_obj, session=None):

        captured["schema_session"] = session

        return 7



    async def fake_insert_record(session, event_obj):

        captured["insert_session"] = session

        event_obj.id = 99

        return True



    async def fake_process_changes(event_obj, session=None):

        captured["changes_session"] = session

        captured["change_event_id"] = event_obj.id



    monkeypatch.setattr(

        "db_monitor.ingestion.event_storage.persist.db_write_duration_seconds",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        event_storage.schema_discovery,

        "process_event",

        fake_process_schema,

    )

    monkeypatch.setattr(

        "db_monitor.ingestion.event_storage.persist._insert_event_record",

        fake_insert_record,

    )

    monkeypatch.setattr(

        event_storage.change_processor,

        "process_event",

        fake_process_changes,

    )



    inserted = await event_storage._store_event_graph_with_retries(

        lambda: FakeSession(),

        event,

    )



    assert inserted is True

    assert event.id == 99

    assert event.source_table_id == 7

    assert captured["change_event_id"] == 99

    assert captured["schema_session"] is captured["insert_session"]

    assert captured["insert_session"] is captured["changes_session"]





@pytest.mark.anyio

async def test_store_event_graph_skips_changes_for_duplicates(monkeypatch):

    event = Event(

        event_type="u",

        event_time=datetime.now(timezone.utc),

        user_id=None,

        service_name="orderdb",

        kafka_topic="orderdb.public.orders",

        kafka_partition=1,

        kafka_offset=23,

        event_data={"after": {"id": 1}},

        raw_payload="{}",

        operation="UPDATE",

    )

    change_calls = 0



    async def fake_process_schema(_event_obj, session=None):

        return 7



    async def fake_insert_record(_session, _event_obj):

        return False



    async def fake_process_changes(_event_obj, session=None):

        nonlocal change_calls

        change_calls += 1



    monkeypatch.setattr(

        "db_monitor.ingestion.event_storage.persist.db_write_duration_seconds",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        event_storage.schema_discovery,

        "process_event",

        fake_process_schema,

    )

    monkeypatch.setattr(

        "db_monitor.ingestion.event_storage.persist._insert_event_record",

        fake_insert_record,

    )

    monkeypatch.setattr(

        event_storage.change_processor,

        "process_event",

        fake_process_changes,

    )



    inserted = await event_storage._store_event_graph_with_retries(

        lambda: FakeSession(),

        event,

    )



    assert inserted is False

    assert event.id is None

    assert event.source_table_id == 7

    assert change_calls == 0





def test_checkpoint_rows_for_events_keeps_highest_offset_per_partition(

) -> None:

    now = datetime.now(timezone.utc)

    events = [

        Event(

            event_type="u",

            event_time=now,

            service_name="orderdb",

            kafka_topic="orderdb.public.orders",

            kafka_partition=0,

            kafka_offset=10,

            raw_payload="{}",

            operation="UPDATE",

        ),

        Event(

            event_type="u",

            event_time=now,

            service_name="orderdb",

            kafka_topic="orderdb.public.orders",

            kafka_partition=0,

            kafka_offset=12,

            raw_payload="{}",

            operation="UPDATE",

        ),

        Event(

            event_type="u",

            event_time=now,

            service_name="orderdb",

            kafka_topic="orderdb.public.orders",

            kafka_partition=1,

            kafka_offset=5,

            raw_payload="{}",

            operation="UPDATE",

        ),

    ]



    checkpoints = recovery._checkpoint_rows_for_events(events)



    assert checkpoints == [

        {

            "consumer_group": settings.broker.kafka_consumer_group,

            "broker_kind": "kafka",

            "broker_destination": "orderdb.public.orders",

            "broker_substream": "0",

            "broker_position": "12",

            "kafka_topic": "orderdb.public.orders",

            "kafka_partition": 0,

            "kafka_offset": 12,

            "last_event_time": now,

        },

        {

            "consumer_group": settings.broker.kafka_consumer_group,

            "broker_kind": "kafka",

            "broker_destination": "orderdb.public.orders",

            "broker_substream": "1",

            "broker_position": "5",

            "kafka_topic": "orderdb.public.orders",

            "kafka_partition": 1,

            "kafka_offset": 5,

            "last_event_time": now,

        },

    ]





def test_checkpoint_rows_for_rabbitmq_use_broker_metadata() -> None:

    now = datetime.now(timezone.utc)

    events = [

        Event(

            event_type="u",

            event_time=now,

            service_name="orderdb",

            kafka_topic="cdc.orders",

            kafka_partition=0,

            kafka_offset=44,

            raw_payload="{}",

            operation="UPDATE",

        ),

        Event(

            event_type="u",

            event_time=now,

            service_name="orderdb",

            kafka_topic="cdc.orders",

            kafka_partition=0,

            kafka_offset=45,

            raw_payload="{}",

            operation="UPDATE",

        ),

    ]



    checkpoints = recovery._checkpoint_rows_for_events(

        events,

        consumer_group="rabbit-group",

        broker_kind="rabbitmq",

    )



    assert checkpoints == [

        {

            "consumer_group": "rabbit-group",

            "broker_kind": "rabbitmq",

            "broker_destination": "cdc.orders",

            "broker_substream": "",

            "broker_position": "45",

            "kafka_topic": None,

            "kafka_partition": None,

            "kafka_offset": None,

            "last_event_time": now,

        }

    ]





@pytest.mark.anyio

async def test_process_single_event_commits_after_dlq_persist(monkeypatch):

    event = Event(

        event_type="u",

        event_time=datetime.now(timezone.utc),

        user_id=None,

        service_name="orderdb",

        kafka_topic="orderdb.public.orders",

        kafka_partition=2,

        kafka_offset=44,

        event_data={"after": {"id": 1}},

        raw_payload="{}",

        operation="UPDATE",

    )

    consumer = FakeConsumer()

    checkpoint_events: list[list[Event]] = []

    commit_recorded: list[bool] = []



    async def fake_store(*_args, **_kwargs):

        raise RuntimeError("boom")



    async def fake_send_to_dlq(*_args, **_kwargs):

        return True



    async def fake_persist_checkpoints(

        events,

        consumer_group=None,

        broker_kind="kafka",

    ):

        del consumer_group

        del broker_kind

        checkpoint_events.append(events)



    def fake_record_successful_commit(_runtime):

        commit_recorded.append(True)



    monkeypatch.setattr(

        batch_processing,

        "_store_event_graph_with_retries",

        fake_store,

    )

    monkeypatch.setattr(batch_processing, "send_to_dlq", fake_send_to_dlq)

    monkeypatch.setattr(

        batch_processing,

        "persist_consumer_checkpoints",

        fake_persist_checkpoints,

    )

    monkeypatch.setattr(

        batch_processing,

        "_record_successful_commit",

        fake_record_successful_commit,

    )

    monkeypatch.setattr(

        batch_processing,

        "kafka_commit_duration_seconds",

        FakeTimerMetric(),

    )



    await consumer_batch._process_single_event(

        event,

        consumer,

        producer=None,

        enable_dlq=True,

        raw_data=event.raw_payload,

        runtime=consumer_mod.consumer_runtime,

    )



    assert consumer.commit_calls == 1

    assert checkpoint_events == [[event]]

    assert commit_recorded == [True]





@pytest.mark.anyio

async def test_process_single_event_acks_duplicates(monkeypatch):

    event = Event(

        event_type="u",

        event_time=datetime.now(timezone.utc),

        user_id=None,

        service_name="orderdb",

        kafka_topic="orderdb.public.orders",

        kafka_partition=0,

        kafka_offset=55,

        event_data={"after": {"id": 1}},

        raw_payload="{}",

        operation="UPDATE",

    )

    message = FakeBrokerMessage("orderdb.public.orders", event.raw_payload)

    persisted: list[list[Event]] = []

    runtime = consumer_mod._get_consumer_runtime("duplicate-cluster")

    runtime["last_commit_at"] = None



    async def fake_store(*_args, **_kwargs):

        return False



    async def fake_persist_consumer_checkpoints(

        events,

        consumer_group,

        broker_kind="kafka",

        session_factory=None,

    ):

        del consumer_group

        del broker_kind

        del session_factory

        persisted.append(list(events))



    monkeypatch.setattr(

        batch_processing,

        "_store_event_graph_with_retries",

        fake_store,

    )

    monkeypatch.setattr(

        batch_processing,

        "persist_consumer_checkpoints",

        fake_persist_consumer_checkpoints,

    )

    monkeypatch.setattr(

        batch_processing,

        "kafka_commit_duration_seconds",

        FakeTimerMetric(),

    )



    processed = await consumer_batch._process_single_event(

        event,

        message,

        runtime=runtime,

        cluster_name="duplicate-cluster",

    )



    assert processed is True

    assert message.acked == 1

    assert persisted == [[event]]

    assert runtime["last_commit_at"] is not None





@pytest.mark.anyio

async def test_handle_message_processing_error_continues_after_dlq(

    monkeypatch,

):

    msg = FakeBrokerMessage(

        "orderdb.public.orders",

        '{"not":"valid for parser path"}',

        partition=2,

        offset=91,

    )



    metrics_state = {

        "failed": FakeTimerMetric(),

    }

    captured = {}



    async def fake_send_to_dlq(

        dlq_publisher,

        event,

        error,

        raw_message=None,

        dlq_destination="db-monitor-dlq",

        broker_kind="kafka",

    ):

        captured["event"] = event

        captured["error"] = error

        captured["raw_message"] = raw_message

        captured["dlq_destination"] = dlq_destination

        captured["broker_kind"] = broker_kind

        return True



    monkeypatch.setattr(

        consumer_dlq,

        "events_failed_total",

        metrics_state["failed"],

    )

    monkeypatch.setattr(consumer_dlq, "send_to_dlq", fake_send_to_dlq)



    should_continue = await consumer_dlq._handle_message_processing_error(

        msg=msg,

        raw_payload="{bad-json}",

        exc=ValueError("parse failed"),

        dlq_publisher=FakeDeadLetterPublisher(),

        dlq_destination="db-monitor-dlq",

        enable_dlq=True,

        broker_kind="kafka",

    )



    assert should_continue is True

    assert metrics_state["failed"].value == 1

    assert captured["event"].kafka_topic == "orderdb.public.orders"

    assert captured["event"].kafka_partition == 2

    assert captured["event"].kafka_offset == 91

    assert captured["event"].event_type == "unparsed"

    assert captured["event"].operation == "UNKNOWN"

    assert captured["raw_message"] == b"{bad-json}"





@pytest.mark.anyio

async def test_handle_message_processing_error_stops_when_dlq_persist_fails(

    monkeypatch,

):

    msg = FakeBrokerMessage(

        "orderdb.public.orders",

        "{}",

        partition=1,

        offset=9,

    )

    metrics_state = {

        "failed": FakeTimerMetric(),

    }



    async def fake_send_to_dlq(*args, **kwargs):

        return False



    monkeypatch.setattr(

        consumer_dlq,

        "events_failed_total",

        metrics_state["failed"],

    )

    monkeypatch.setattr(consumer_dlq, "send_to_dlq", fake_send_to_dlq)



    should_continue = await consumer_dlq._handle_message_processing_error(

        msg=msg,

        raw_payload="{}",

        exc=RuntimeError("boom"),

        dlq_publisher=FakeDeadLetterPublisher(),

        dlq_destination="db-monitor-dlq",

        enable_dlq=True,

        broker_kind="kafka",

    )



    assert should_continue is False

    assert metrics_state["failed"].value == 1





@pytest.mark.anyio

async def test_handle_message_processing_error_stops_when_dlq_disabled(

    monkeypatch,

):

    msg = FakeBrokerMessage(

        "orderdb.public.orders",

        "{}",

        partition=1,

        offset=9,

    )

    metrics_state = {

        "failed": FakeTimerMetric(),

    }



    monkeypatch.setattr(

        consumer_dlq,

        "events_failed_total",

        metrics_state["failed"],

    )



    should_continue = await consumer_dlq._handle_message_processing_error(

        msg=msg,

        raw_payload="{}",

        exc=RuntimeError("boom"),

        dlq_publisher=FakeDeadLetterPublisher(),

        dlq_destination="db-monitor-dlq",

        enable_dlq=False,

        broker_kind="kafka",

    )



    assert should_continue is False

    assert metrics_state["failed"].value == 1





@pytest.mark.anyio

async def test_broadcast_event_delivers_webhooks(monkeypatch):

    event = Event(

        id=77,

        event_type="UPDATE",

        event_time=datetime.now(timezone.utc),

        user_id="user-1",

        service_name="orderdb",

        kafka_topic="orders.events",

        kafka_partition=0,

        kafka_offset=10,

        source_table_id=4,

        row_identity={"id": 5},

        event_data={"payload": {"after": {"id": 5}}},

        raw_payload="{}",

        operation="UPDATE",

    )

    websocket_messages = []

    webhook_messages = []



    async def fake_broadcast(

        message,

        event_id=None,

        tenant_id=None,

        **_kwargs,

    ):

        websocket_messages.append((message, event_id))



    async def fake_send_message(message):

        webhook_messages.append(message)



    monkeypatch.setattr(

        broadcast.ws_manager,

        "broadcast",

        fake_broadcast,

    )

    monkeypatch.setattr(

        broadcast.webhook_notifier,

        "send_message",

        fake_send_message,

    )



    await broadcast._broadcast_event(event)



    assert websocket_messages == [

        (

            {

                "type": "new_event",

                "event": {

                    "id": 77,

                    "event_type": "UPDATE",

                    "event_time": event.event_time.isoformat(),

                    "user_id": "user-1",

                    "service_name": "orderdb",

                    "operation": "UPDATE",

                    "source_table_id": 4,

                    "row_identity": {"id": 5},

                    "event_data": {"payload": {"after": {"id": 5}}},

                },

            },

            77,

        )

    ]

    assert webhook_messages == [websocket_messages[0][0]]





@pytest.mark.anyio

async def test_broadcast_event_persists_webhook_failures_to_dlq(

    monkeypatch,

):

    event = Event(

        id=88,

        event_type="UPDATE",

        event_time=datetime.now(timezone.utc),

        user_id="user-1",

        service_name="orderdb",

        kafka_topic="orders.events",

        kafka_partition=0,

        kafka_offset=10,

        source_table_id=4,

        row_identity={"id": 5},

        event_data={"payload": {"after": {"id": 5}}},

        raw_payload='{"payload":{"after":{"id":5}}}',

        operation="UPDATE",

    )

    persisted: list[tuple[Event, str, str, str]] = []



    async def fake_broadcast(

        message,

        event_id=None,

        tenant_id=None,

        **_kwargs,

    ):

        del message

        del event_id



    class FakeWebhookNotifier:

        async def send_message(self, payload):

            del payload

            return [

                {

                    "url": "https://hooks.example/fail",

                    "error": "permanent failure",

                }

            ]



    async def fake_persist_dead_letter_event(

        event_obj,

        raw_payload,

        error,

        broker_kind="kafka",

        session_factory=None,

    ):

        del session_factory

        persisted.append((event_obj, raw_payload, error, broker_kind))

        return 12



    monkeypatch.setattr(

        broadcast.ws_manager,

        "broadcast",

        fake_broadcast,

    )

    monkeypatch.setattr(

        broadcast,

        "webhook_notifier",

        FakeWebhookNotifier(),

    )

    monkeypatch.setattr(

        broadcast,

        "_persist_dead_letter_event",

        fake_persist_dead_letter_event,

    )



    await broadcast._broadcast_event(event)



    assert persisted == [

        (

            event,

            event.raw_payload,

            (

                "Webhook delivery to https://hooks.example/fail failed: "

                "permanent failure"

            ),

            "webhook",

        )

    ]





@pytest.mark.anyio

async def test_message_loop_flushes_partial_batch_when_topic_goes_idle(

    monkeypatch,

):

    """A burst smaller than batch_size must still reach the DB."""



    class IdleConsumer(FakeBrokerConsumerAdapter):

        async def _iterate(self):

            for message in self.messages:

                yield message

            # Topic is quiet: no further message will wake the batch loop.

            await asyncio.Event().wait()



    payload = json.dumps(

        {

            "op": "c",

            "ts_ms": 1_700_000_000_000,

            "source": {

                "name": "orderdb",

                "db": "orderdb",

                "schema": "public",

                "table": "orders",

            },

            "after": {"id": 1, "status": "pending"},

        }

    )

    messages = [

        FakeBrokerMessage("orderdb.public.orders", payload, offset=offset)

        for offset in range(3)

    ]

    consumer = IdleConsumer(messages)

    flushed: list[list[Event]] = []



    async def fake_process_batch(batch, ack_batch, *_args, **_kwargs):

        flushed.append([event for event, _raw, _msg in batch])

        await ack_batch([msg for _event, _raw, msg in batch])

        return True



    monkeypatch.setattr(consumer_loop, "_process_batch", fake_process_batch)

    monkeypatch.setattr(

        consumer_loop,

        "BATCH_FLUSH_TIMEOUT_SECONDS",

        0.05,

    )



    runtime = {"last_message_at": None}

    task = asyncio.create_task(

        consumer_loop._message_loop(

            consumer,

            cluster_name="idle-batch-test",

            broker_kind="kafka",

            consumer_group="group-idle",

            dlq_publisher=None,

            dlq_destination="db-monitor-dlq",

            enable_dlq=False,

            enable_batch=True,

            batch_size=100,

            runtime=runtime,

            breaker=consumer_loop.RuntimeCircuitBreaker(),

        )

    )

    try:

        for _ in range(100):

            if flushed:

                break

            await asyncio.sleep(0.02)

    finally:

        task.cancel()

        with pytest.raises(asyncio.CancelledError):

            await task



    assert len(flushed) == 1

    assert len(flushed[0]) == 3

    assert [message.acked for message in messages] == [1, 1, 1]





@pytest.mark.anyio

async def test_consumer_task_assigns_explicit_topic_partitions(monkeypatch):

    fake_consumer = None



    def fake_consumer_factory(*topics, **kwargs):

        nonlocal fake_consumer

        fake_consumer = FakeAssignedConsumer(*topics, **kwargs)

        return fake_consumer



    async def fake_refresh_dead_letter_backlog_metric(*_args, **_kwargs):

        return 0



    monkeypatch.setattr(

        "db_monitor.ingestion.brokers.kafka.AIOKafkaConsumer",

        fake_consumer_factory,

    )

    monkeypatch.setattr(

        consumer_mod,

        "refresh_dead_letter_backlog_metric",

        fake_refresh_dead_letter_backlog_metric,

    )



    await consumer_mod.consumer_task(ConsumerConfig(
        cluster_name="placement-test",
        bootstrap_servers=["kafka-a:9092"],
        consumer_group="group-a",
        topic_partitions={"orders.events": [0, 2]},
        enable_dlq=False,
        enable_batch=False,
    ))


    assert fake_consumer is not None

    assert fake_consumer.started is True

    assert fake_consumer.stopped is True

    assert fake_consumer.topics == ()

    # Manual partition assignment (topic_partitions provided) does not use
    # a consumer group, so group_id must not be set.
    assert "group_id" not in fake_consumer.kwargs

    assert [

        (partition.topic, partition.partition)

        for partition in fake_consumer.assignments

    ] == [("orders.events", 0), ("orders.events", 2)]





@pytest.mark.anyio

async def test_consumer_task_reconnects_after_message_loop_failure(monkeypatch):

    runtime = consumer_mod._get_consumer_runtime("reconnect-midstream")

    consumers = []

    loop_snapshots = []

    loop_calls = 0



    class FakeReconnectConsumer:

        def __init__(self):

            self.stopped = False



        async def stop(self):

            self.stopped = True



    async def fake_connect(*_args, **_kwargs):

        consumer = FakeReconnectConsumer()

        consumers.append(consumer)

        return consumer



    async def fake_message_loop(*_args, **_kwargs):

        nonlocal loop_calls

        loop_calls += 1

        if loop_calls == 1:

            raise RuntimeError("broker disconnected")

        loop_snapshots.append(dict(runtime))



    async def fake_refresh_dead_letter_backlog_metric(*_args, **_kwargs):

        return 0



    monkeypatch.setattr(consumer_mod, "_connect_consumer", fake_connect)

    monkeypatch.setattr(consumer_mod, "_message_loop", fake_message_loop)

    monkeypatch.setattr(consumer_mod, "_reconnect_delay", lambda _attempt: 0.0)

    monkeypatch.setattr(

        consumer_mod,

        "refresh_dead_letter_backlog_metric",

        fake_refresh_dead_letter_backlog_metric,

    )



    await consumer_mod.consumer_task(ConsumerConfig(
        cluster_name="reconnect-midstream",
        broker_kind="kafka",
        consumer_group="group-a",
        topics=["orders.events"],
        enable_dlq=False,
        enable_batch=False,
    ))


    assert len(consumers) == 2

    assert all(consumer.stopped for consumer in consumers)

    assert loop_snapshots[0]["reconnecting"] is True

    assert loop_snapshots[0]["reconnect_attempts"] == 1

    assert runtime["reconnecting"] is False

    assert runtime["running"] is False





def test_reconnect_delay_reaches_and_caps_at_60_seconds() -> None:

    assert consumer_mod._reconnect_delay(1) == 1.0

    assert consumer_mod._reconnect_delay(2) == 2.0

    assert consumer_mod._reconnect_delay(5) == 16.0

    assert consumer_mod._reconnect_delay(6) == 32.0

    assert consumer_mod._reconnect_delay(7) == 60.0

    assert consumer_mod._reconnect_delay(100) == 60.0





@pytest.mark.anyio

async def test_consumer_task_fails_fast_on_configuration_error(monkeypatch):

    """A ValueError (bad SASL/TLS config) must not enter the reconnect loop."""

    runtime = consumer_mod._get_consumer_runtime("misconfigured")



    async def fake_connect(*_args, **_kwargs):

        raise ValueError(

            "Kafka security protocol 'SASL_SSL' requires SASL credentials"

        )



    async def fake_refresh_dead_letter_backlog_metric(*_args, **_kwargs):

        return 0



    monkeypatch.setattr(consumer_mod, "_connect_consumer", fake_connect)

    monkeypatch.setattr(

        consumer_mod,

        "refresh_dead_letter_backlog_metric",

        fake_refresh_dead_letter_backlog_metric,

    )

    monkeypatch.setattr(

        consumer_mod,

        "_reconnect_delay",

        lambda _attempt: pytest.fail("configuration errors must not be retried"),

    )



    with pytest.raises(ValueError, match="requires SASL credentials"):

        await consumer_mod.consumer_task(ConsumerConfig(
            cluster_name="misconfigured",
            broker_kind="kafka",
            consumer_group="group-a",
            topics=["orders.events"],
            enable_dlq=False,
            enable_batch=False,
        ))


    assert runtime["running"] is False

    assert runtime["reconnecting"] is False

    assert "requires SASL credentials" in runtime["last_error"]





@pytest.mark.anyio

async def test_consumer_task_resets_backoff_after_healthy_connection(

    monkeypatch,

):

    loop_calls = 0

    delays = []



    class FakeReconnectConsumer:

        async def stop(self):

            return None



    async def fake_connect(*_args, **_kwargs):

        return FakeReconnectConsumer()



    async def fake_message_loop(*_args, **_kwargs):

        nonlocal loop_calls

        loop_calls += 1

        if loop_calls < 3:

            raise RuntimeError("broker disconnected")



    async def fake_refresh_dead_letter_backlog_metric(*_args, **_kwargs):

        return 0



    monotonic_values = iter([0.0, 0.0, 100.0, 200.0, 300.0])



    def fake_monotonic() -> float:

        return next(monotonic_values)



    def fake_reconnect_delay(attempt: int) -> float:

        delays.append(attempt)

        return 0.0



    monkeypatch.setattr(consumer_mod, "_connect_consumer", fake_connect)

    monkeypatch.setattr(consumer_mod, "_message_loop", fake_message_loop)

    monkeypatch.setattr(consumer_mod, "_reconnect_delay", fake_reconnect_delay)

    monkeypatch.setattr(

        consumer_mod,

        "time",

        SimpleNamespace(monotonic=fake_monotonic),

    )

    monkeypatch.setattr(

        consumer_mod,

        "refresh_dead_letter_backlog_metric",

        fake_refresh_dead_letter_backlog_metric,

    )



    await consumer_mod.consumer_task(ConsumerConfig(
        cluster_name="reconnect-healthy-reset",
        broker_kind="kafka",
        consumer_group="group-a",
        topics=["orders.events"],
        enable_dlq=False,
        enable_batch=False,
    ))


    assert loop_calls == 3

    assert delays == [1, 1]





@pytest.mark.anyio

async def test_consumer_task_retries_after_connection_failure(monkeypatch):

    consumers = []

    connect_calls = 0

    loop_calls = 0



    class FakeReconnectConsumer:

        def __init__(self):

            self.stopped = False



        async def stop(self):

            self.stopped = True



    async def fake_connect(*_args, **_kwargs):

        nonlocal connect_calls

        connect_calls += 1

        if connect_calls == 1:

            raise RuntimeError("broker unavailable")

        consumer = FakeReconnectConsumer()

        consumers.append(consumer)

        return consumer



    async def fake_message_loop(*_args, **_kwargs):

        nonlocal loop_calls

        loop_calls += 1



    async def fake_refresh_dead_letter_backlog_metric(*_args, **_kwargs):

        return 0



    monkeypatch.setattr(consumer_mod, "_connect_consumer", fake_connect)

    monkeypatch.setattr(consumer_mod, "_message_loop", fake_message_loop)

    monkeypatch.setattr(consumer_mod, "_reconnect_delay", lambda _attempt: 0.0)

    monkeypatch.setattr(

        consumer_mod,

        "refresh_dead_letter_backlog_metric",

        fake_refresh_dead_letter_backlog_metric,

    )



    await consumer_mod.consumer_task(ConsumerConfig(
        cluster_name="reconnect-startup",
        broker_kind="kafka",
        consumer_group="group-a",
        topics=["orders.events"],
        enable_dlq=False,
        enable_batch=False,
    ))


    assert connect_calls == 2

    assert loop_calls == 1

    assert len(consumers) == 1

    assert consumers[0].stopped is True





@pytest.mark.anyio

async def test_consumer_task_processes_rabbitmq_messages(monkeypatch):

    runtime = consumer_mod._get_consumer_runtime("rabbit-cluster")

    broker_message = FakeBrokerMessage(

        "cdc.orders",

        '{"event_type": "u", "after": {"id": 7}}',

        offset=44,

    )

    consumer_adapter = FakeBrokerConsumerAdapter([broker_message])

    dlq_publisher = FakeDeadLetterPublisher()

    persisted_checkpoints: list[tuple[list[Event], str]] = []



    async def fake_refresh_dead_letter_backlog_metric(*_args, **_kwargs):

        return 0



    async def fake_store_event_graph_with_retries(*_args, **_kwargs):

        event = _args[1]

        event.id = 101

        return True



    async def fake_persist_consumer_checkpoints(

        events,

        consumer_group,

        broker_kind="kafka",

        session_factory=None,

    ):

        del broker_kind

        del session_factory

        persisted_checkpoints.append((list(events), consumer_group))



    def fake_build_message_consumer(**kwargs):

        assert kwargs["broker_kind"] == "rabbitmq"

        assert kwargs["connection_url"] == "amqp://rabbit/"

        assert kwargs["queue_names"] == ["cdc.orders"]

        return consumer_adapter



    def fake_build_dead_letter_publisher(**kwargs):

        assert kwargs["broker_kind"] == "rabbitmq"

        assert kwargs["connection_url"] == "amqp://rabbit/"

        return dlq_publisher



    monkeypatch.setattr(

        consumer_mod,

        "refresh_dead_letter_backlog_metric",

        fake_refresh_dead_letter_backlog_metric,

    )

    monkeypatch.setattr(

        batch_processing,

        "_store_event_graph_with_retries",

        fake_store_event_graph_with_retries,

    )

    monkeypatch.setattr(

        batch_processing,

        "persist_consumer_checkpoints",

        fake_persist_consumer_checkpoints,

    )

    monkeypatch.setattr(

        "db_monitor.consumer.connection.build_message_consumer",

        fake_build_message_consumer,

    )

    monkeypatch.setattr(

        consumer_mod,

        "build_dead_letter_publisher",

        fake_build_dead_letter_publisher,

    )



    monkeypatch.setattr(

        "db_monitor.consumer.loop.events_consumed_total",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        batch_processing,

        "events_processed_total",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        batch_core,

        "events_processed_total",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        batch_processing,

        "kafka_commit_duration_seconds",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        batch_core,

        "kafka_commit_duration_seconds",

        FakeTimerMetric(),

    )



    await consumer_mod.consumer_task(ConsumerConfig(
        cluster_name="rabbit-cluster",
        broker_kind="rabbitmq",
        consumer_group="rabbit-group",
        topics=["cdc.orders"],
        connection_url="amqp://rabbit/",
        queue_names=["cdc.orders"],
        prefetch_count=25,
        dlq_destination="rabbit-dlq",
        enable_dlq=True,
        enable_batch=False,
    ))


    assert consumer_adapter.started is True

    assert consumer_adapter.stopped is True

    assert dlq_publisher.started is True

    assert dlq_publisher.stopped is True

    assert broker_message.acked == 1

    assert persisted_checkpoints[0][1] == "rabbit-group"

    assert runtime["broker_kind"] == "rabbitmq"





@pytest.mark.anyio

async def test_consumer_task_acks_filtered_events(monkeypatch):

    runtime = consumer_mod._get_consumer_runtime("rabbit-filtered")

    runtime["last_commit_at"] = None

    broker_message = FakeBrokerMessage(

        "cdc.orders",

        '{"event_type": "u", "after": {"id": 7}}',

        offset=45,

    )

    consumer_adapter = FakeBrokerConsumerAdapter([broker_message])

    persisted_checkpoints: list[tuple[list[Event], str]] = []



    async def fake_refresh_dead_letter_backlog_metric(*_args, **_kwargs):

        return 0



    async def fake_persist_consumer_checkpoints(

        events,

        consumer_group,

        broker_kind="kafka",

        session_factory=None,

    ):

        del broker_kind

        del session_factory

        persisted_checkpoints.append((list(events), consumer_group))



    def fake_build_message_consumer(**kwargs):

        assert kwargs["broker_kind"] == "rabbitmq"

        return consumer_adapter



    def fake_build_dead_letter_publisher(**kwargs):

        return None



    def fake_should_process(_event):

        return False



    async def fail_store_event_graph(*_args, **_kwargs):

        raise AssertionError("Filtered events should not be persisted")



    monkeypatch.setattr(

        consumer_mod,

        "refresh_dead_letter_backlog_metric",

        fake_refresh_dead_letter_backlog_metric,

    )

    monkeypatch.setattr(

        consumer_checkpoint,

        "persist_consumer_checkpoints",

        fake_persist_consumer_checkpoints,

    )

    monkeypatch.setattr(

        "db_monitor.consumer.connection.build_message_consumer",

        fake_build_message_consumer,

    )

    monkeypatch.setattr(

        consumer_mod,

        "build_dead_letter_publisher",

        fake_build_dead_letter_publisher,

    )

    monkeypatch.setattr(

        consumer_batch,

        "_store_event_graph_with_retries",

        fail_store_event_graph,

    )

    monkeypatch.setattr(

        "db_monitor.consumer.loop.events_consumed_total",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        consumer_checkpoint,

        "kafka_commit_duration_seconds",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        "db_monitor.consumer.loop.event_pipeline.should_process",

        fake_should_process,

    )



    await consumer_mod.consumer_task(ConsumerConfig(
        cluster_name="rabbit-filtered",
        broker_kind="rabbitmq",
        consumer_group="rabbit-group",
        topics=["cdc.orders"],
        connection_url="amqp://rabbit/",
        queue_names=["cdc.orders"],
        enable_dlq=False,
        enable_batch=False,
    ))


    assert broker_message.acked == 1

    assert persisted_checkpoints[0][1] == "rabbit-group"

    assert runtime["last_commit_at"] is not None





@pytest.mark.anyio

async def test_consumer_task_skips_tombstone_messages(monkeypatch):

    runtime = consumer_mod._get_consumer_runtime("rabbit-tombstone")

    runtime["last_commit_at"] = None

    broker_message = FakeBrokerMessage("cdc.orders", None, offset=47)

    consumer_adapter = FakeBrokerConsumerAdapter([broker_message])



    async def fake_refresh_dead_letter_backlog_metric(*_args, **_kwargs):

        return 0



    def fake_build_message_consumer(**kwargs):

        assert kwargs["broker_kind"] == "rabbitmq"

        return consumer_adapter



    def fake_build_dead_letter_publisher(**kwargs):

        return None



    async def fail_store_event_graph(*_args, **_kwargs):

        raise AssertionError("Tombstones should not be persisted")



    monkeypatch.setattr(

        consumer_mod,

        "refresh_dead_letter_backlog_metric",

        fake_refresh_dead_letter_backlog_metric,

    )

    monkeypatch.setattr(

        "db_monitor.consumer.connection.build_message_consumer",

        fake_build_message_consumer,

    )

    monkeypatch.setattr(

        consumer_mod,

        "build_dead_letter_publisher",

        fake_build_dead_letter_publisher,

    )

    monkeypatch.setattr(

        consumer_batch,

        "_store_event_graph_with_retries",

        fail_store_event_graph,

    )



    await consumer_mod.consumer_task(ConsumerConfig(
        cluster_name="rabbit-tombstone",
        broker_kind="rabbitmq",
        consumer_group="rabbit-group",
        topics=["cdc.orders"],
        connection_url="amqp://rabbit/",
        queue_names=["cdc.orders"],
        enable_dlq=False,
        enable_batch=False,
    ))


    assert broker_message.acked == 1

    assert broker_message.nacked == 0

    assert runtime["last_message_at"] is not None





@pytest.mark.anyio

async def test_consumer_task_acks_quota_dropped_events(monkeypatch):

    runtime = consumer_mod._get_consumer_runtime("rabbit-quota")

    runtime["last_commit_at"] = None

    broker_message = FakeBrokerMessage(

        "cdc.orders",

        '{"event_type": "u", "after": {"id": 7}}',

        offset=46,

    )

    consumer_adapter = FakeBrokerConsumerAdapter([broker_message])

    persisted_checkpoints: list[tuple[list[Event], str]] = []



    async def fake_refresh_dead_letter_backlog_metric(*_args, **_kwargs):

        return 0



    async def fake_persist_consumer_checkpoints(

        events,

        consumer_group,

        broker_kind="kafka",

        session_factory=None,

    ):

        del broker_kind

        del session_factory

        persisted_checkpoints.append((list(events), consumer_group))



    def fake_build_message_consumer(**kwargs):

        assert kwargs["broker_kind"] == "rabbitmq"

        return consumer_adapter



    def fake_build_dead_letter_publisher(**kwargs):

        return None



    def fake_should_process(_event):

        return True



    def fake_transform(event):

        return event



    async def fail_store_event_graph(*_args, **_kwargs):

        raise AssertionError("Quota-dropped events should not be persisted")



    async def fake_apply_quota(_event):

        return QuotaDecision(

            allowed=False,

            dropped=True,

            throttled=False,

            sleep_seconds=0.0,

            dimension="source",

            key="orderdb",

            limit=1,

        )



    monkeypatch.setattr(

        settings.ingestion,

        "quota_enabled",

        True,

    )

    monkeypatch.setattr(

        consumer_mod,

        "refresh_dead_letter_backlog_metric",

        fake_refresh_dead_letter_backlog_metric,

    )

    monkeypatch.setattr(

        consumer_checkpoint,

        "persist_consumer_checkpoints",

        fake_persist_consumer_checkpoints,

    )

    monkeypatch.setattr(

        "db_monitor.consumer.connection.build_message_consumer",

        fake_build_message_consumer,

    )

    monkeypatch.setattr(

        consumer_batch,

        "_store_event_graph_with_retries",

        fail_store_event_graph,

    )

    monkeypatch.setattr(

        "db_monitor.consumer.loop.events_consumed_total",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        consumer_checkpoint,

        "kafka_commit_duration_seconds",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        "db_monitor.consumer.handlers.ingestion_quota_dropped_total",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        "db_monitor.consumer.loop.ingestion_quota_throttled_total",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        "db_monitor.consumer.loop.ingestion_quota_sleep_seconds",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        "db_monitor.consumer.loop.event_pipeline.should_process",

        fake_should_process,

    )

    monkeypatch.setattr(

        "db_monitor.consumer.loop.event_pipeline.transform",

        fake_transform,

    )

    monkeypatch.setattr(

        "db_monitor.consumer.loop.quota_limiter.apply",

        fake_apply_quota,

    )



    await consumer_mod.consumer_task(ConsumerConfig(
        cluster_name="rabbit-quota",
        broker_kind="rabbitmq",
        consumer_group="rabbit-group",
        topics=["cdc.orders"],
        connection_url="amqp://rabbit/",
        queue_names=["cdc.orders"],
        enable_dlq=False,
        enable_batch=False,
    ))


    assert broker_message.acked == 1

    assert persisted_checkpoints[0][1] == "rabbit-group"

    assert runtime["last_commit_at"] is not None





@pytest.mark.anyio

async def test_process_single_event_requeues_rabbitmq_message_on_dlq_failure(

    monkeypatch,

):

    event = Event(

        event_type="u",

        event_time=datetime.now(timezone.utc),

        user_id=None,

        service_name="orderdb",

        kafka_topic="orderdb.public.orders",

        kafka_partition=0,

        kafka_offset=10,

        event_data={"after": {"id": 1}},

        raw_payload="{}",

        operation="UPDATE",

    )

    message = FakeBrokerMessage("orderdb.public.orders", event.raw_payload)



    async def fake_store(*_args, **_kwargs):

        raise RuntimeError("boom")



    async def fake_send_to_dlq(*_args, **_kwargs):

        return False



    monkeypatch.setattr(

        batch_processing,

        "_store_event_graph_with_retries",

        fake_store,

    )

    monkeypatch.setattr(batch_processing, "send_to_dlq", fake_send_to_dlq)



    processed = await consumer_batch._process_single_event(

        event,

        message,

        enable_dlq=True,

        raw_data=event.raw_payload,

        runtime=consumer_mod.consumer_runtime,

        broker_kind="rabbitmq",

    )



    assert processed is False

    assert message.acked == 0

    assert message.nacked == 1





@pytest.mark.anyio

async def test_process_batch_requeues_rabbitmq_messages_on_dlq_failure(

    monkeypatch,

):

    event = Event(

        event_type="u",

        event_time=datetime.now(timezone.utc),

        user_id=None,

        service_name="orderdb",

        kafka_topic="orderdb.public.orders",

        kafka_partition=0,

        kafka_offset=11,

        event_data={"after": {"id": 2}},

        raw_payload="{}",

        operation="UPDATE",

    )

    message = FakeBrokerMessage("orderdb.public.orders", event.raw_payload)



    async def fake_store(*_args, **_kwargs):

        raise RuntimeError("boom")



    async def fake_send_to_dlq(*_args, **_kwargs):

        return False



    monkeypatch.setattr(

        settings.ingestion,

        "bulk_write_enabled",

        False,

    )

    monkeypatch.setattr(

        batch_processing,

        "_store_event_graph_with_retries",

        fake_store,

    )

    monkeypatch.setattr(batch_processing, "send_to_dlq", fake_send_to_dlq)



    processed = await consumer_batch._process_batch(

        [(event, event.raw_payload, message)],

        lambda _messages: None,

        dlq_publisher=FakeDeadLetterPublisher(),

        dlq_destination="rabbit-dlq",

        enable_dlq=True,

        runtime=consumer_mod.consumer_runtime,

        consumer_group="rabbit-group",

        broker_kind="rabbitmq",

    )



    assert processed is False

    assert message.acked == 0

    assert message.nacked == 1





@pytest.mark.anyio

async def test_process_batch_uses_bulk_write_path(monkeypatch):

    event = Event(

        event_type="u",

        event_time=datetime.now(timezone.utc),

        user_id=None,

        service_name="orderdb",

        kafka_topic="orderdb.public.orders",

        kafka_partition=0,

        kafka_offset=12,

        event_data={"after": {"id": 3}},

        raw_payload="{}",

        operation="UPDATE",

    )

    event.id = 202

    message = FakeBrokerMessage("orderdb.public.orders", event.raw_payload)

    acked_batches: list[list[FakeBrokerMessage]] = []



    async def fake_store_batch(*_args, **_kwargs):

        return {

            (

                event.kafka_topic,

                event.kafka_partition,

                event.kafka_offset,

            )

        }



    async def fail_individual_store(*_args, **_kwargs):

        raise AssertionError("Bulk path should not call per-event store")



    async def fake_ack(messages):

        acked_batches.append(list(messages))

        for broker_message in messages:

            await broker_message.ack_callback()



    async def fake_persist_checkpoints(

        events,

        consumer_group,

        broker_kind="kafka",

        session_factory=None,

    ):

        del events

        del consumer_group

        del broker_kind

        del session_factory



    async def fake_broadcast(_event, **_kwargs):

        return None



    monkeypatch.setattr(

        settings.ingestion,

        "bulk_write_enabled",

        True,

    )

    monkeypatch.setattr(

        batch_core,

        "_store_batch_graph_with_retries",

        fake_store_batch,

    )

    monkeypatch.setattr(

        batch_processing,

        "_store_event_graph_with_retries",

        fail_individual_store,

    )

    monkeypatch.setattr(

        batch_core,

        "kafka_commit_duration_seconds",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        batch_core,

        "events_processed_total",

        FakeTimerMetric(),

    )



    processed = await consumer_batch._process_batch(

        [(event, event.raw_payload, message)],

        fake_ack,

        dlq_publisher=FakeDeadLetterPublisher(),

        dlq_destination="rabbit-dlq",

        enable_dlq=True,

        runtime=consumer_mod.consumer_runtime,

        consumer_group="rabbit-group",

        broker_kind="rabbitmq",

    )



    assert processed is True

    assert message.acked == 1

    assert len(acked_batches) == 1





@pytest.mark.anyio

async def test_process_batch_publishes_one_backplane_notification(monkeypatch):

    batch = []

    inserted_keys = set()

    for offset, event_id in ((21, 501), (22, 502)):

        event = Event(

            event_type="u",

            event_time=datetime.now(timezone.utc),

            user_id=None,

            service_name="orderdb",

            kafka_topic="orderdb.public.orders",

            kafka_partition=0,

            kafka_offset=offset,

            event_data={"after": {"id": offset}},

            raw_payload="{}",

            operation="UPDATE",

        )

        event.id = event_id

        batch.append(

            (

                event,

                event.raw_payload,

                FakeBrokerMessage("orderdb.public.orders", event.raw_payload),

            )

        )

        inserted_keys.add(

            (event.kafka_topic, event.kafka_partition, event.kafka_offset)

        )



    backplane_events: list[list[int]] = []

    batch_broadcast_calls: int = 0



    async def fake_store_batch(*_args, **_kwargs):

        return inserted_keys



    async def fake_batch_broadcast(events, **_kwargs):

        nonlocal batch_broadcast_calls

        batch_broadcast_calls += 1



    async def fake_publish_event_notifications(event_ids):

        backplane_events.append(list(event_ids))



    async def fake_ack(_messages):

        return None



    async def fake_persist_checkpoints(

        events,

        consumer_group,

        broker_kind="kafka",

        session_factory=None,

    ):

        del events, consumer_group, broker_kind, session_factory



    monkeypatch.setattr(settings.ingestion, "bulk_write_enabled", True)

    monkeypatch.setattr(

        batch_core,

        "_store_batch_graph_with_retries",

        fake_store_batch,

    )

    monkeypatch.setattr(

        batch_core.ws_manager,

        "broadcast_batch",

        fake_batch_broadcast,

    )

    monkeypatch.setattr(

        batch_core.ws_manager,

        "publish_event_notifications",

        fake_publish_event_notifications,

    )

    monkeypatch.setattr(

        batch_core,

        "kafka_commit_duration_seconds",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        batch_core,

        "events_processed_total",

        FakeTimerMetric(),

    )



    processed = await consumer_batch._process_batch(

        batch,

        fake_ack,

        dlq_publisher=FakeDeadLetterPublisher(),

        dlq_destination="rabbit-dlq",

        enable_dlq=True,

        runtime=consumer_mod.consumer_runtime,

        consumer_group="rabbit-group",

        broker_kind="rabbitmq",

    )



    assert processed is True

    assert batch_broadcast_calls == 1

    assert backplane_events == [[501, 502]]





@pytest.mark.anyio

async def test_process_batch_falls_back_when_bulk_write_fails(monkeypatch):

    event = Event(

        event_type="u",

        event_time=datetime.now(timezone.utc),

        user_id=None,

        service_name="orderdb",

        kafka_topic="orderdb.public.orders",

        kafka_partition=0,

        kafka_offset=13,

        event_data={"after": {"id": 4}},

        raw_payload="{}",

        operation="UPDATE",

    )

    event.id = 303

    message = FakeBrokerMessage("orderdb.public.orders", event.raw_payload)

    fallback_store_calls = 0



    async def fail_store_batch(*_args, **_kwargs):

        raise RuntimeError("bulk failed")



    async def fake_store(*_args, **_kwargs):

        nonlocal fallback_store_calls

        fallback_store_calls += 1

        return True



    async def fake_ack(messages):

        for broker_message in messages:

            await broker_message.ack_callback()



    async def fake_persist_checkpoints(

        events,

        consumer_group,

        broker_kind="kafka",

        session_factory=None,

    ):

        del events

        del consumer_group

        del broker_kind

        del session_factory



    monkeypatch.setattr(

        settings.ingestion,

        "bulk_write_enabled",

        True,

    )

    monkeypatch.setattr(

        batch_core,

        "_store_batch_graph_with_retries",

        fail_store_batch,

    )

    monkeypatch.setattr(

        batch_processing,

        "_store_event_graph_with_retries",

        fake_store,

    )

    monkeypatch.setattr(

        batch_core.ws_manager,

        "broadcast_batch",

        lambda *args, **kwargs: None,

    )

    monkeypatch.setattr(

        batch_core,

        "kafka_commit_duration_seconds",

        FakeTimerMetric(),

    )

    monkeypatch.setattr(

        batch_processing,

        "events_processed_total",

        FakeTimerMetric(),

    )



    processed = await consumer_batch._process_batch(

        [(event, event.raw_payload, message)],

        fake_ack,

        dlq_publisher=FakeDeadLetterPublisher(),

        dlq_destination="rabbit-dlq",

        enable_dlq=True,

        runtime=consumer_mod.consumer_runtime,

        consumer_group="rabbit-group",

        broker_kind="rabbitmq",

    )



    assert processed is True

    assert fallback_store_calls == 1

    assert message.acked == 1





@pytest.mark.anyio

async def test_refresh_dead_letter_backlog_metric_updates_runtime_and_gauge():

    """The function updates ``consumer_runtimes`` (plural, the per-cluster

    runtime dicts) and sets ``dlq_records_pending`` gauge.  It does **not**

    modify ``consumer_runtime`` (singular) directly — register a cluster

    to verify the update.

    """

    # Register a cluster runtime so the function has something to update

    cluster_name = "test-cluster"

    runtime = consumer_mod._get_consumer_runtime(cluster_name)

    runtime["dlq_messages_total"] = 0

    consumer_mod.dlq_records_pending.set(0)



    pending_count = await consumer_mod.refresh_dead_letter_backlog_metric(

        lambda: FakeCountSession(3)

    )



    assert pending_count == 3

    # The function writes to consumer_runtimes (plural), not consumer_runtime

    assert (

        consumer_mod.consumer_runtimes[cluster_name]["dlq_messages_total"]

        == 3

    )

    assert consumer_mod.dlq_records_pending._value.get() == 3





@pytest.mark.anyio

async def test_replay_dead_letter_event_records_aggregates_results(

    monkeypatch,

):

    async def fake_replay_dead_letter_event_record(

        dlq_event_id: int,

        session_factory=None,

    ):

        del session_factory

        if dlq_event_id == 1:

            return {"dlq_event_id": 1, "status": "replayed"}

        if dlq_event_id == 2:

            return {"dlq_event_id": 2, "status": "duplicate"}

        raise RuntimeError("replay failed")



    monkeypatch.setattr(

        dlq,

        "replay_dead_letter_event_record",

        fake_replay_dead_letter_event_record,

    )



    result = await dlq.replay_dead_letter_event_records(

        limit=3,

        session_factory=lambda: FakeScalarIdsSession([1, 2, 3]),

    )



    assert result["count"] == 3

    assert result["replayed_count"] == 1

    assert result["duplicate_count"] == 1

    assert result["failed_count"] == 1

    assert result["results"][2]["status"] == "failed"





def test_build_replay_event_restores_rabbitmq_location(monkeypatch) -> None:

    parsed_event = SimpleNamespace(

        event_type="u",

        event_time=datetime.now(timezone.utc),

        user_id=None,

        service_name="orderdb",

        event_data={"payload": {"op": "u"}},

        raw_payload="{}",

    )



    monkeypatch.setattr(

        dlq,

        "parse_event_payload",

        lambda _raw_payload: parsed_event,

    )



    replay_event = dlq._build_replay_event(

        DeadLetterEvent(

            broker_kind="rabbitmq",

            broker_destination="cdc.orders",

            broker_substream="",

            broker_position="44",

            kafka_topic=None,

            kafka_partition=None,

            kafka_offset=None,

            raw_payload="{}",

            service_name="orderdb",

        )

    )



    assert replay_event.kafka_topic == "cdc.orders"

    assert replay_event.kafka_partition == 0

    assert replay_event.kafka_offset == 44





def test_get_consumer_health_aggregates_multiple_cluster_runtimes() -> None:

    consumer_mod.consumer_runtime.clear()

    consumer_mod.consumer_runtime.update(

        {

            "running": True,

            "connected": True,

            "topics": ["orders.events"],

            "last_error": None,

            "last_message_at": "2026-05-22T10:00:00+00:00",

            "last_commit_at": "2026-05-22T10:00:01+00:00",

            "lag_by_partition": {"default:orders.events:0": 1},

            "lag_total": 1,

            "dlq_messages_total": 2,

        }

    )

    consumer_mod.consumer_runtimes.clear()

    consumer_mod.consumer_runtimes.update(

        {

            "default": consumer_mod.consumer_runtime,

            "secondary": {

                "running": True,

                "connected": False,

                "topics": ["shipping.events"],

                "last_error": "timeout",

                "last_message_at": "2026-05-22T10:00:02+00:00",

                "last_commit_at": None,

                "lag_by_partition": {"secondary:shipping.events:1": 4},

                "lag_total": 4,

                "dlq_messages_total": 2,

            },

        }

    )

    consumer_mod.cluster_circuit_breakers.clear()

    consumer_mod.cluster_circuit_breakers.update(

        {

            "default": consumer_mod.CircuitBreaker(

                metric_name="test_default"

            ),

            "secondary": consumer_mod.CircuitBreaker(

                metric_name="test_secondary"

            ),

        }

    )

    consumer_mod.cluster_circuit_breakers["secondary"].state = "open"



    health = consumer_mod.get_consumer_health()



    assert health["status"] == "unhealthy"

    assert health["running"] is True

    assert health["connected"] is False

    assert health["lag_total"] == 5

    assert health["topics"] == ["orders.events", "shipping.events"]

    assert health["circuit_breaker_state"] == "open"

    assert "secondary" in health["clusters"]

    assert health["clusters"]["secondary"]["last_error"] == "timeout"





def test_refresh_runtime_lag_replaces_stale_partition_entries() -> None:

    runtime: dict[str, object] = {

        "lag_by_partition": {"default:orders:9": 1234},

        "lag_total": 1234,

    }



    consumer_mod._refresh_runtime_lag(

        runtime,

        "default",

        {("orders", 0): 40, ("orders", 1): 2},

    )



    assert runtime["lag_by_partition"] == {

        "default:orders:0": 40,

        "default:orders:1": 2,

    }

    assert runtime["lag_total"] == 42





@pytest.mark.anyio

async def test_kafka_lag_snapshot_reports_broker_side_lag() -> None:

    from aiokafka import TopicPartition



    from db_monitor.ingestion.brokers.kafka import KafkaConsumerAdapter



    class FakeConsumer:

        def assignment(self):

            return [TopicPartition("orders", 0), TopicPartition("orders", 1)]



        async def end_offsets(self, partitions):

            return {

                TopicPartition("orders", 0): 100,

                TopicPartition("orders", 1): 50,

            }



        async def position(self, topic_partition):

            return 90 if topic_partition.partition == 0 else 50



    adapter = KafkaConsumerAdapter(

        bootstrap_servers="localhost:9092",

        consumer_group="group",

        topics=["orders"],

        topic_partitions=None,

    )

    adapter._consumer = FakeConsumer()



    snapshot = await adapter.lag_snapshot()



    assert snapshot == {("orders", 0): 10, ("orders", 1): 0}
