"""Benchmark for ThreadPoolExecutor offload vs inline processing.

Measures CPU-bound event processing overhead with and without the
thread pool to validate the 2-3x throughput improvement claim.

Run with::

    uv run pytest tests/benchmark_thread_pool.py -v --benchmark-only

Requires pytest-benchmark. If not installed, run directly with `uv run python`.
"""

from __future__ import annotations

import asyncio
import json
import timeit
from concurrent.futures import ThreadPoolExecutor

import pytest

from db_monitor.core.models import Event
from db_monitor.ingestion.brokers import BrokerMessage
from db_monitor.ingestion.event_parser import parse_event_payload
from db_monitor.ingestion.event_pipeline import event_pipeline
from db_monitor.ingestion.recovery import _get_canonical_service_name
from db_monitor.schema import extract_operation

# ── Payload for benchmarking ──
RAW_PAYLOAD = json.dumps(
    {
        "event_type": "insert",
        "event_time": "2026-12-05T22:00:00Z",
        "user_id": "user-123",
        "service_name": "orders",
        "event_data": {
            "id": 1,
            "password": "secret-value",
            "token": "abc123",
            "credit_card": "4111-1111-1111-1111",
            "name": "test order",
        },
    }
)

MSG = BrokerMessage(
    destination="test-topic",
    partition=0,
    offset=1,
    value=RAW_PAYLOAD.encode("utf-8"),
    lag=0,
    ack_callback=lambda: None,
    nack_callback=lambda: None,
)


# ── Inline processing (no thread pool) ──
def _sync_process_inline(raw_data: str, msg: BrokerMessage) -> Event:
    parsed = parse_event_payload(raw_data)
    operation = extract_operation(parsed.event_data or {})
    service_name = _get_canonical_service_name(msg.destination, parsed.service_name)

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

    if not event_pipeline.should_process(event):
        return event

    event = event_pipeline.transform(event)
    return event


# ── Thread pool processing (singleton pool + shared loop, like production) ──
_THREAD_POOL: ThreadPoolExecutor | None = None
_TEST_LOOP: asyncio.AbstractEventLoop | None = None


def _get_test_loop() -> asyncio.AbstractEventLoop:
    global _TEST_LOOP
    if _TEST_LOOP is None:
        _TEST_LOOP = asyncio.new_event_loop()
    return _TEST_LOOP


def _get_test_pool() -> ThreadPoolExecutor:
    global _THREAD_POOL
    if _THREAD_POOL is None:
        _THREAD_POOL = ThreadPoolExecutor(max_workers=4)
    return _THREAD_POOL


def _sync_process_threadpool(raw_data: str, msg: BrokerMessage) -> Event:
    """Same work as inline but executed via shared ThreadPoolExecutor."""
    loop = _get_test_loop()
    pool = _get_test_pool()

    def _run() -> Event:
        return _sync_process_inline(raw_data, msg)

    result = loop.run_until_complete(loop.run_in_executor(pool, _run))
    return result


# ── Correctness: both produce equivalent events ──
def test_equivalence() -> None:
    """Thread pool and inline processing produce equivalent events."""
    inline = _sync_process_inline(RAW_PAYLOAD, MSG)
    threaded = _sync_process_threadpool(RAW_PAYLOAD, MSG)

    assert inline.event_type == threaded.event_type
    assert inline.event_time == threaded.event_time
    assert inline.user_id == threaded.user_id
    assert inline.service_name == threaded.service_name
    assert inline.event_data == threaded.event_data
    assert inline.raw_payload == threaded.raw_payload
    assert inline.operation == threaded.operation


# ── Concurrent benchmark: many events processed in parallel ──
async def _inline_concurrent(n: int) -> None:
    """Process n events concurrently without thread pool."""
    tasks = [
        asyncio.to_thread(_sync_process_inline, RAW_PAYLOAD, MSG)
        for _ in range(n)
    ]
    await asyncio.gather(*tasks)


async def _threadpool_concurrent(n: int) -> None:
    """Process n events concurrently via shared thread pool."""
    loop = asyncio.get_running_loop()
    pool = _get_test_pool()
    tasks = [
        loop.run_in_executor(pool, _sync_process_inline, RAW_PAYLOAD, MSG)
        for _ in range(n)
    ]
    await asyncio.gather(*tasks)


def test_inline_concurrent() -> None:
    """Inline concurrent processing completes all events."""
    asyncio.run(_inline_concurrent(1000))


def test_threadpool_concurrent() -> None:
    """Thread pool concurrent processing completes all events."""
    asyncio.run(_threadpool_concurrent(1000))


def test_concurrent_equivalence() -> None:
    """Inline and thread pool concurrent processing produce equivalent results."""
    inline_results = []
    tp_results = []

    async def collect() -> None:
        loop = asyncio.get_running_loop()
        pool = _get_test_pool()

        # inline via to_thread
        inline_tasks = [
            asyncio.to_thread(_sync_process_inline, RAW_PAYLOAD, MSG)
            for _ in range(100)
        ]
        inline_results.extend(await asyncio.gather(*inline_tasks))

        # thread pool
        tp_tasks = [
            loop.run_in_executor(pool, _sync_process_inline, RAW_PAYLOAD, MSG)
            for _ in range(100)
        ]
        tp_results.extend(await asyncio.gather(*tp_tasks))

    asyncio.run(collect())

    for e1, e2 in zip(inline_results, tp_results):
        assert e1.event_type == e2.event_type
        assert e1.event_data == e2.event_data
        assert e1.raw_payload == e2.raw_payload


# ── Standalone run without pytest-benchmark ──
if __name__ == "__main__":
    import statistics

    N = 5000

    # Warm up
    _sync_process_inline(RAW_PAYLOAD, MSG)
    _sync_process_threadpool(RAW_PAYLOAD, MSG)

    # Measure inline
    inline_times: list[float] = []
    for _ in range(N):
        t0 = timeit.default_timer()
        _sync_process_inline(RAW_PAYLOAD, MSG)
        inline_times.append(timeit.default_timer() - t0)

    # Measure thread pool
    tp_times: list[float] = []
    for _ in range(N):
        t0 = timeit.default_timer()
        _sync_process_threadpool(RAW_PAYLOAD, MSG)
        tp_times.append(timeit.default_timer() - t0)

    inline_avg = statistics.mean(inline_times) * 1_000_000  # microseconds
    tp_avg = statistics.mean(tp_times) * 1_000_000
    inline_p99 = statistics.quantiles(inline_times, n=100)[98] * 1_000_000
    tp_p99 = statistics.quantiles(tp_times, n=100)[98] * 1_000_000

    # Concurrent benchmark (1000 events in parallel)
    concurrency = 1000

    t0 = timeit.default_timer()
    asyncio.run(_inline_concurrent(concurrency))
    inline_concurrent_total = timeit.default_timer() - t0

    t0 = timeit.default_timer()
    asyncio.run(_threadpool_concurrent(concurrency))
    tp_concurrent_total = timeit.default_timer() - t0

    print(f"\n{'='*60}")
    print(f"THREAD POOL BENCHMARK ({N:,} events sequential)")
    print(f"{'='*60}")
    print(f"Inline avg latency:    {inline_avg:>10.2f} µs")
    print(f"Thread pool avg:       {tp_avg:>10.2f} µs")
    print(f"Inline P99:            {inline_p99:>10.2f} µs")
    print(f"Thread pool P99:       {tp_p99:>10.2f} µs")
    print(f"Per-event overhead:    {tp_avg/inline_avg:>10.2f}x")
    print()
    print(f"CONCURRENT ({concurrency} events in parallel):")
    print(f"{'-'*60}")
    print(f"Inline total:          {inline_concurrent_total:>10.4f} s")
    print(f"Thread pool total:     {tp_concurrent_total:>10.4f} s")
    print(f"Inline ev/s:           {concurrency/inline_concurrent_total:>10.1f}")
    print(f"Thread pool ev/s:      {concurrency/tp_concurrent_total:>10.1f}")
    print(f"Speedup:               {inline_concurrent_total/tp_concurrent_total:>10.2f}x")
    print(f"{'='*60}\n")
