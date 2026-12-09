"""Consumer message processing loop."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor

from db_monitor.core.config import settings
from db_monitor.core.models import Event
from db_monitor.ingestion.brokers import BrokerMessage, DeadLetterPublisher
from db_monitor.ingestion.event_parser import parse_event_payload
from db_monitor.ingestion.event_pipeline import event_pipeline
from db_monitor.ingestion.quota import quota_limiter
from db_monitor.ingestion.recovery import _get_canonical_service_name
from db_monitor.ingestion.runtime_state import (
    CircuitBreaker as RuntimeCircuitBreaker,
    ConsumerStopRequested,
    _update_runtime_lag,
    _utc_now_iso,
)
from db_monitor.metrics import (
    events_consumed_total,
    ingestion_quota_sleep_seconds,
    ingestion_quota_throttled_total,
)
from db_monitor.schema import extract_operation
from db_monitor.tracing import start_span
from db_monitor.consumer.batch import _fallback_event_from_message, _process_batch, _process_single_event
from db_monitor.consumer.checkpoint import _ack_message_and_record_progress
from db_monitor.consumer.dlq import _handle_message_processing_error
from db_monitor.consumer.handlers import _handle_filtered_event, _handle_quota_dropped_event

logger = logging.getLogger(__name__)

# Throughput instrumentation: log phase timings when enabled via env var.
_LOG_CONSUMER_PHASES = os.getenv("LOG_CONSUMER_PHASES", "false").lower() == "true"


def _log_phase(phase: str, duration: float, count: int = 0) -> None:
    """Log a consumer phase duration for throughput analysis."""
    if _LOG_CONSUMER_PHASES:
        count_str = f" ({count} events)" if count else ""
        logger.info(
            "CONSUMER_PHASE phase=%s duration_ms=%.1f%s",
            phase,
            duration * 1000,
            count_str,
        )

AnyConsumer = object  # Union of KafkaConsumerAdapter | RabbitMQConsumerAdapter

# Flush a partial batch after this many idle seconds. Without an idle flush a
# burst smaller than ``batch_size`` on a quiet topic never reaches the DB.
# Configurable via BATCH_FLUSH_TIMEOUT_SECONDS env var. Default 1.0s (was
# hardcoded 5.0s, which caused partial-batch stalls when per-worker throughput
# is below batch_size/5s — e.g. 6 workers × ~1088 ev/s × 5s = ~32k ev/s, but a
# batch_size of 5000 needs 4.6s per worker to fill, right at the 5s boundary).
BATCH_FLUSH_TIMEOUT_SECONDS = float(os.getenv("BATCH_FLUSH_TIMEOUT_SECONDS", "1.0"))

# Thread pool for CPU-bound work (JSON parsing, PII masking, transformations).
# Kept at 4 workers: json.loads() is GIL-bound in CPython so extra threads add
# contention without parallelism.  Parsing runs synchronously in the event loop
# (see _process_event_sync) to avoid thread context-switch overhead.
_CPU_POOL: ThreadPoolExecutor | None = None


def _get_cpu_pool() -> ThreadPoolExecutor:
    """Get or create the thread pool for CPU-bound event processing.

    Retained for potential future use; parsing currently runs synchronously.
    """
    global _CPU_POOL
    if _CPU_POOL is None:
        _CPU_POOL = ThreadPoolExecutor(max_workers=4)
    return _CPU_POOL


def _process_event_sync(
    raw_data: str,
    msg: BrokerMessage,
    cluster_name: str,
    broker_kind: str,
) -> tuple[Event, bool]:
    """Process a single event synchronously (CPU-bound work).

    Returns the event and whether it passed filtering. Runs in the event loop
    directly (no thread pool) because ``json.loads`` is GIL-bound in CPython:
    extra threads add contention without parallelism. Blocking the event loop
    during batch parsing is acceptable since each worker process owns its loop
    and has no concurrent async work during a batch.
    """
    parsed = parse_event_payload(raw_data)
    operation = extract_operation(parsed.event_data or {})
    service_name = _get_canonical_service_name(
        msg.destination,
        parsed.service_name,
    )

    event = Event(
        event_type=parsed.event_type,
        event_time=parsed.event_time,
        user_id=parsed.user_id,
        service_name=service_name,
        kafka_topic=msg.destination,
        kafka_partition=msg.partition,
        kafka_offset=msg.offset,
        event_data=parsed.event_data,
        raw_payload=parsed.raw_payload,
        operation=operation,
    )

    # Apply filtering and transformation (masking, custom processors).  The
    # filter result is returned so route_sequential does not re-evaluate
    # should_process() for every event (eliminating a duplicate per-event call).
    should_pass = event_pipeline.should_process(event)
    if not should_pass:
        return event, False  # Return untransformed; filtering handled by caller

    event = event_pipeline.transform(event)
    return event, True


async def _process_event_cpu(
    raw_data: str,
    msg: BrokerMessage,
    cluster_name: str,
    broker_kind: str,
) -> tuple[Event, bool]:
    """Process a single event in the thread pool (CPU-bound work).

    Retained for potential future use; parsing currently runs synchronously
    via ``_process_event_sync`` because ``json.loads`` is GIL-bound.
    """
    loop = asyncio.get_running_loop()
    cpu_pool = _get_cpu_pool()
    return await loop.run_in_executor(cpu_pool, _process_event_sync, raw_data, msg, cluster_name, broker_kind)


async def _message_loop(
    consumer: AnyConsumer,
    *,
    cluster_name: str,
    broker_kind: str,
    consumer_group: str,
    dlq_publisher: DeadLetterPublisher | None,
    dlq_destination: str,
    enable_dlq: bool,
    enable_batch: bool,
    batch_size: int,
    runtime: dict[str, object],
    breaker: RuntimeCircuitBreaker,
) -> None:
    """Process messages from the consumer in a loop with batching support."""
    batch: list[tuple[Event, str, BrokerMessage]] = []
    batch_timeout = BATCH_FLUSH_TIMEOUT_SECONDS
    last_batch_time: float = 0.0

    # Pump the (potentially blocking) adapter iterator into a queue so the
    # batch loop can wake up on a timeout.  Reading the adapter directly means
    # a partial batch only flushes when the next message arrives, which
    # strands quiet-topic bursts smaller than `batch_size` in memory forever.
    message_queue: asyncio.Queue[BrokerMessage | None] = asyncio.Queue(
        maxsize=max(batch_size, 1) * 2
    )
    pump_error: BaseException | None = None

    async def _pump_messages() -> None:
        nonlocal pump_error
        try:
            async for incoming in consumer:  # type: ignore[attr-defined]
                await message_queue.put(incoming)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:  # noqa: BLE001 - re-raised by caller
            pump_error = exc
        finally:
            await message_queue.put(None)

    pump_task = asyncio.create_task(_pump_messages())

    try:
        while True:
            # Check circuit breaker before pulling messages; if open, back off
            # and let already-queued messages wait rather than draining the
            # queue faster than the DB can absorb.
            if not breaker.can_execute():
                logger.warning(
                    "Circuit breaker open for cluster '%s', skipping message processing",
                    cluster_name,
                )
                await asyncio.sleep(1.0)
                continue

            # Wait for the first message (blocking, with timeout for partial
            # batch flush).  Then drain any additional messages already in the
            # queue so we can process them concurrently through the CPU pool.
            timeout: float | None = None
            if batch:
                elapsed = (
                    asyncio.get_event_loop().time() - last_batch_time
                )
                timeout = max(0.0, batch_timeout - elapsed)

            queue_wait_start = time.perf_counter()
            try:
                first_msg = await asyncio.wait_for(
                    message_queue.get(),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                queue_wait_ms = (time.perf_counter() - queue_wait_start) * 1000
                _log_phase("queue_wait_timeout", queue_wait_ms / 1000, len(batch))
                batch_processed = await _process_batch(
                    batch,
                    consumer.ack_batch,  # type: ignore[union-attr,attr-defined]
                    dlq_publisher,
                    dlq_destination,
                    enable_dlq,
                    runtime,
                    cluster_name,
                    consumer_group,
                    broker_kind,
                )
                if not batch_processed:
                    raise ConsumerStopRequested(
                        "Batch timeout flush aborted before ack."
                    )
                batch = []
                continue

            if first_msg is None:
                break

            messages: list[BrokerMessage] = [first_msg]
            while len(messages) < batch_size:
                try:
                    extra = message_queue.get_nowait()
                    if extra is None:
                        # Shutdown sentinel — put it back so the outer loop
                        # can see it on the next iteration.
                        await message_queue.put(extra)
                        break
                    messages.append(extra)
                except asyncio.QueueEmpty:
                    break

            drain_ms = (time.perf_counter() - queue_wait_start) * 1000
            _log_phase("queue_wait_and_drain", drain_ms / 1000, len(messages))

            tombstones = [m for m in messages if m.value is None]
            regular = [m for m in messages if m.value is not None]

            for msg in tombstones:
                logger.debug(
                    "Skipping tombstone destination=%s partition=%d offset=%d",
                    msg.destination,
                    msg.partition,
                    msg.offset,
                )
                await msg.ack_callback()
                runtime["last_message_at"] = _utc_now_iso()

            # ---- Synchronous CPU-bound parsing (JSON, PII masking, transforms) ----
            # Runs in the event loop directly (no thread pool) because json.loads
            # is GIL-bound in CPython: threads add contention without parallelism.
            parse_start = time.perf_counter()
            # parsed entries are (Event, should_pass, decoded_data_str, BrokerMessage)
            # so the decoder runs once and the filter result is carried forward,
            # avoiding a duplicate should_process() call in route_sequential.
            parsed: list[tuple[Event, bool, str, BrokerMessage]] = []
            if regular:
                # Decode each message value once; reuse the decoded string in
                # both parse results and the parsed tuple to avoid redundant
                # bytes->str conversion on every event.
                decoded_values = [m.value.decode("utf-8") for m in regular]
                parse_results = [
                    _process_event_sync(data, m, cluster_name, broker_kind)
                    for data, m in zip(decoded_values, regular)
                ]
                parsed = list(
                    zip(
                        [r[0] for r in parse_results],  # Event
                        [r[1] for r in parse_results],  # should_pass flag
                        decoded_values,
                        regular,
                    )
                )
            parse_ms = (time.perf_counter() - parse_start) * 1000
            _log_phase("parse_cpu_pool", parse_ms / 1000, len(regular))

            # ---- Sequential per-event routing (filter, quota, batch) ----
            # One tracing span covers the whole route_sequential pass instead of
            # one per event.  Prometheus gauges are updated once per batch after
            # the loop instead of per event (label lookups are expensive).
            route_start = time.perf_counter()
            events_consumed_count = 0
            # Single timestamp for the whole batch instead of one per event.
            batch_now_iso = _utc_now_iso()

            _route_span = (
                start_span(
                    "kafka.consumer.route_batch",
                    attributes={
                        "db_monitor.cluster": cluster_name,
                        "messaging.system": broker_kind,
                        "messaging.destination.name": (
                            parsed[0][3].destination if parsed else "unknown"
                        ),
                        "db_monitor.event_count": len(parsed),
                    },
                )
                if parsed
                else contextlib.nullcontext()
            )
            with _route_span:
                for event, should_pass, data, msg in parsed:
                    current_event: Event | None = event

                    runtime["last_message_at"] = batch_now_iso
                    lag_val = msg.lag
                    _update_runtime_lag(
                        runtime,
                        cluster_name,
                        msg.destination,
                        msg.partition,
                        msg.offset,
                        lag_val,
                    )

                    events_consumed_count += 1

                    try:
                        if not should_pass:
                            await _handle_filtered_event(
                                event=event,
                                msg=msg,
                                runtime=runtime,
                                cluster_name=cluster_name,
                                consumer_group=consumer_group,
                                broker_kind=broker_kind,
                                breaker=breaker,
                            )
                            continue

                        if settings.ingestion.quota_enabled:
                            quota_decision = await quota_limiter.apply(event)
                            if quota_decision.throttled:
                                ingestion_quota_throttled_total.labels(
                                    dimension=quota_decision.dimension or "unknown",
                                    identity=quota_decision.key or "unknown",
                                ).inc()
                                ingestion_quota_sleep_seconds.observe(
                                    quota_decision.sleep_seconds
                                )

                            if not quota_decision.allowed:
                                await _handle_quota_dropped_event(
                                    event=event,
                                    msg=msg,
                                    quota_decision=quota_decision,
                                    runtime=runtime,
                                    cluster_name=cluster_name,
                                    consumer_group=consumer_group,
                                    broker_kind=broker_kind,
                                    breaker=breaker,
                                )
                                continue

                        if enable_batch:
                            if not batch:
                                last_batch_time = asyncio.get_event_loop().time()
                            batch.append((event, data, msg))
                            batch_elapsed = (
                                asyncio.get_event_loop().time()
                                - last_batch_time
                            )
                            if (
                                len(batch) >= batch_size
                                or batch_elapsed >= batch_timeout
                            ):
                                batch_start = time.perf_counter()
                                batch_processed = await _process_batch(
                                    batch,
                                    consumer.ack_batch,  # type: ignore[union-attr,attr-defined]
                                    dlq_publisher,
                                    dlq_destination,
                                    enable_dlq,
                                    runtime,
                                    cluster_name,
                                    consumer_group,
                                    broker_kind,
                                )
                                batch_ms = (time.perf_counter() - batch_start) * 1000
                                _log_phase("batch_persist", batch_ms / 1000, len(batch))
                                if not batch_processed:
                                    raise ConsumerStopRequested(
                                        "Batch processing aborted before ack."
                                    )
                                batch = []
                        else:
                            processed = await _process_single_event(
                                event,
                                msg,
                                dlq_publisher=dlq_publisher,
                                dlq_destination=dlq_destination,
                                enable_dlq=enable_dlq,
                                raw_data=data,
                                runtime=runtime,
                                cluster_name=cluster_name,
                                consumer_group=consumer_group,
                                broker_kind=broker_kind,
                            )
                            if not processed:
                                raise ConsumerStopRequested(
                                    "Message processing aborted before ack."
                                )

                        breaker.record_success()

                    except asyncio.CancelledError:
                        logger.info("Consumer task received cancellation signal")
                        raise
                    except ConsumerStopRequested:
                        breaker.record_failure()
                        raise
                    except Exception as e:
                        logger.exception("Error processing message: %s", e)
                        raw_payload = (
                            msg.value.decode("utf-8", errors="replace")
                            if msg.value is not None
                            else ""
                        )
                        should_continue = await _handle_message_processing_error(
                            msg=msg,
                            raw_payload=raw_payload,
                            exc=e,
                            dlq_publisher=dlq_publisher,
                            dlq_destination=dlq_destination,
                            enable_dlq=enable_dlq,
                            broker_kind=broker_kind,
                        )
                        breaker.record_failure()
                        if not should_continue:
                            raise

                        fallback_event = (
                            current_event
                            if current_event is not None
                            else _fallback_event_from_message(msg, raw_payload)
                        )
                        acknowledged = await _ack_message_and_record_progress(
                            msg=msg,
                            event=fallback_event,
                            runtime=runtime,
                            cluster_name=cluster_name,
                            consumer_group=consumer_group,
                            broker_kind=broker_kind,
                        )
                        if not acknowledged:
                            raise ConsumerStopRequested(
                                "DLQ-handled message could not be acknowledged."
                        )

            # Batch Prometheus counter increment: one call per batch instead of
            # one per event, avoiding per-event label lookups.
            if events_consumed_count:
                _first_event = parsed[0][0] if parsed else None
                events_consumed_total.labels(
                    service=_first_event.service_name or "unknown"
                    if _first_event
                    else "unknown",
                    operation=_first_event.operation or "unknown"
                    if _first_event
                    else "unknown",
                ).inc(events_consumed_count)

            route_ms = (time.perf_counter() - route_start) * 1000
            _log_phase("route_sequential", route_ms / 1000, len(parsed))

    finally:
        pump_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pump_task

    # Flush remaining batch on graceful consumer exit
    if batch:
        batch_processed = await _process_batch(
            batch,
            consumer.ack_batch,  # type: ignore[union-attr,attr-defined]
            dlq_publisher,
            dlq_destination,
            enable_dlq,
            runtime,
            cluster_name,
            consumer_group,
            broker_kind,
        )
        if not batch_processed:
            raise ConsumerStopRequested("Final batch processing aborted before ack.")

    if pump_error is not None:
        raise pump_error
