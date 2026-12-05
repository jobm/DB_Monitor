"""Benchmark for DB batch write optimization.

Measures the end-to-end batch persistence path:
1. Schema discovery (table + column upserts)
2. Row identity population
3. Event insert (COPY staging + INSERT SELECT ON CONFLICT)
4. Change extraction + bulk column change insert
5. Checkpoint persistence

Run standalone::

    uv run python tests/benchmark_batch_write.py
"""

from __future__ import annotations

import asyncio
import json
import statistics
import timeit
from collections.abc import AsyncIterator
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from db_monitor.core.models import Event, MonitoredColumn, MonitoredTable
from db_monitor.extensions import AsyncSessionLocal
from db_monitor.ingestion.changes import ChangeProcessor
from db_monitor.ingestion.event_storage import (
    _store_batch_graph_with_retries,
)
from db_monitor.metrics import db_write_duration_seconds
from db_monitor.schema import SchemaDiscovery

# ── Test fixtures ─────────────────────────────────────────────────────


def make_event(
    idx: int,
    topic: str = "orders",
    partition: int = 0,
    offset: int | None = None,
) -> Event:
    """Build a synthetic Event with CDC-style payload."""
    import datetime as _dt

    return Event(
        event_type="insert",
        event_time=_dt.datetime.now(_dt.timezone.utc),
        user_id=f"user-{idx}",
        service_name="orders",
        kafka_topic=topic,
        kafka_partition=partition,
        kafka_offset=offset if offset is not None else idx,
        event_data={
            "op": "c",
            "after": {
                "id": idx,
                "name": f"order-{idx}",
                "password": "secret-value",
            },
        },
        raw_payload=json.dumps({"op": "c", "after": {"id": idx}}),
        operation="INSERT",
    )


# ── Benchmark: full batch path ────────────────────────────────────────


async def store_batch(
    events: list[Event],
) -> set[tuple[Any, ...]]:
    """Run the full batch persistence path."""
    return await _store_batch_graph_with_retries(
        AsyncSessionLocal,
        events,
        max_retries=1,  # no retry in benchmark
    )


async def bench_batch_sizes(sizes: list[int]) -> dict[int, dict[str, float]]:
    """Run benchmark across different batch sizes."""
    results: dict[int, dict[str, float]] = {}

    # Pre-create monitored tables so schema discovery hits existing rows
    async with AsyncSessionLocal() as session:
        async with session.begin():
            from sqlalchemy.dialects.postgresql import insert as pg_insert

            for i in range(50):
                stmt = (
                    pg_insert(MonitoredTable)
                    .values(
                        service_name="orders",
                        database_name="testdb",
                        table_name=f"table_{i}",
                        topic_name=f"orders.table_{i}",
                        is_active=True,
                    )
                    .on_conflict_do_nothing(
                        index_elements=[
                            "service_name",
                            "database_name",
                            "table_name",
                        ],
                    )
                )
                await session.execute(stmt)

    for size in sizes:
        events = [make_event(i, topic="orders", partition=0, offset=i) for i in range(size)]

        # Warm up
        await store_batch(events[:10])

        times: list[float] = []
        for _ in range(5):
            t0 = timeit.default_timer()
            await store_batch(events)
            elapsed = timeit.default_timer() - t0
            times.append(elapsed)

        results[size] = {
            "avg_s": statistics.mean(times),
            "p99_s": statistics.quantiles(times, n=100)[98] if len(times) >= 2 else times[0],
            "ev_per_s": size / statistics.mean(times),
        }

    return results


async def main() -> None:
    sizes = [50, 100, 250, 500, 1000]
    print("\n" + "=" * 70)
    print("BATCH WRITE BENCHMARK")
    print("=" * 70)
    print(f"{'Batch size':>12} {'Avg (ms)':>12} {'P99 (ms)':>12} {'ev/s':>12}")
    print("-" * 70)

    results = await bench_batch_sizes(sizes)
    for size in sizes:
        r = results[size]
        print(
            f"{size:>12} {r['avg_s']*1000:>12.1f} {r['p99_s']*1000:>12.1f} "
            f"{r['ev_per_s']:>12.0f}"
        )

    print("=" * 70 + "\n")


if __name__ == "__main__":
    asyncio.run(main())
