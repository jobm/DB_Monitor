"""Event persistence with retry for single events and batches."""

from __future__ import annotations

import asyncio
import logging
import os
import random
import time
from typing import Callable, Optional

# When True, skips the anti-join DELETE in copy_events_batch. Safe when the
# events table has been truncated and no duplicate Kafka positions exist.
# Set via INGESTION_SKIP_DEDUP=1 for load-test scenarios.
_SKIP_DEDUP = os.getenv("INGESTION_SKIP_DEDUP", "false").lower() == "true"

# When True, skips schema discovery, row identity, change extraction, and
# checkpoint persistence in _store_batch_graph_with_retries. Only COPY +
# INSERT into the events table is performed. Use for maximum-throughput
# ingestion scenarios where downstream tracking is not required.
_FAST_PATH = os.getenv("INGESTION_FAST_PATH", "false").lower() == "true"

from sqlalchemy.exc import DBAPIError, OperationalError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from db_monitor.core.models import Event
from db_monitor.extensions import AsyncSessionLocal
from db_monitor.ingestion.changes import ChangeProcessor
from db_monitor.ingestion.event_storage.copy import copy_events_batch
from db_monitor.ingestion.event_storage.insert import _insert_event_record
from db_monitor.ingestion.event_storage.identity import (
    _populate_row_identity,
    _populate_row_identity_batch,
)
from db_monitor.ingestion.recovery import _persist_checkpoints_in_session
from db_monitor.metrics import db_write_duration_seconds
from db_monitor.schema import SchemaDiscovery

logger = logging.getLogger(__name__)

# Log sub-phase timings of _store_batch_graph_with_retries for bottleneck analysis.
_LOG_BATCH_PERSIST_PHASES = (
    os.getenv("LOG_BATCH_PERSIST_PHASES", "false").lower() == "true"
)


def _log_batch_phase(phase: str, duration: float, count: int = 0) -> None:
    """Log a batch-persist sub-phase duration for throughput analysis."""
    if _LOG_BATCH_PERSIST_PHASES:
        count_str = f" ({count} events)" if count else ""
        logger.info(
            "BATCH_PERSIST_PHASE phase=%s duration_ms=%.1f%s",
            phase,
            duration * 1000,
            count_str,
        )


schema_discovery = SchemaDiscovery(AsyncSessionLocal)
change_processor = ChangeProcessor(AsyncSessionLocal)

async def _store_event_graph_with_retries(
    session_factory: Callable[[], AsyncSession],
    event_obj: Event,
    max_retries: int = 5,
) -> bool:
    """Persist an event and its derived records with transaction retries."""
    base_delay = 1.0
    last_exc: Optional[BaseException] = None
    for attempt in range(1, max_retries + 1):
        try:
            with db_write_duration_seconds.labels(
                operation=event_obj.operation or "unknown"
            ).time():
                async with session_factory() as session:
                    async with session.begin():
                        table_id = await schema_discovery.process_event(
                            event_obj,
                            session=session,
                        )
                        if table_id:
                            event_obj.source_table_id = table_id

                        await _populate_row_identity(session, event_obj)

                        inserted = await _insert_event_record(
                            session,
                            event_obj,
                        )
                        if inserted and table_id:
                            await change_processor.process_event(
                                event_obj,
                                session=session,
                            )
            return inserted
        except (OperationalError, DBAPIError) as exc:
            wait = base_delay * (2 ** (attempt - 1)) + random.random() * 0.1
            logger.warning(
                "Transient DB error on attempt %d/%d: %s. Retrying in %.2fs",
                attempt,
                max_retries,
                exc,
                wait,
            )
            await asyncio.sleep(wait)
            last_exc = exc
            continue
        except SQLAlchemyError as exc:
            logger.error(
                "Non-retryable DB error when writing event: %s", exc
            )
            raise
    logger.error(
        "Exhausted DB write retries (%d). Raising last exception",
        max_retries,
    )
    if last_exc is None:
        raise RuntimeError("DB write retries exhausted")
    raise last_exc


async def _store_batch_graph_with_retries(
    session_factory: Callable[[], AsyncSession],
    events: list[Event],
    max_retries: int = 5,
    consumer_group: str = "",
    broker_kind: str = "kafka",
) -> set[tuple[str | None, int | None, int | None]]:
    """Persist one batch via bulk event insert and per-event change extraction.

    Checkpoints are persisted within the same transaction to avoid a
    separate DB round trip.

    Returns a set of event-position keys for newly inserted rows.

    Writes each batch in a single transaction with COPY bulk insert,
    schema discovery, change extraction, and checkpoint persistence.
    """
    if not events:
        return set()

    base_delay = 1.0
    last_exc: Optional[BaseException] = None
    for attempt in range(1, max_retries + 1):
        try:
            with db_write_duration_seconds.labels(
                operation="BATCH"
            ).time():
                async with session_factory() as session:
                    async with session.begin():
                        if _FAST_PATH:
                            # Fast path: COPY + INSERT only, skipping schema
                            # discovery, row identity, change extraction, and
                            # checkpoint persistence. Maximum throughput.
                            # skip_returning=True avoids the RETURNING clause
                            # and per-row result-set materialization since IDs
                            # are not needed downstream in fast path.
                            t0 = time.perf_counter()
                            await copy_events_batch(
                                session,
                                events,
                                skip_dedup=_SKIP_DEDUP,
                                skip_returning=True,
                            )
                            t1 = time.perf_counter()
                            _log_batch_phase(
                                "copy_events_batch_fast", t1 - t0, len(events)
                            )

                            # No IDs to map back in fast path; downstream
                            # change processing and checkpoint persistence are
                            # skipped, so event_obj.id is not needed.
                            return set()

                        t0 = time.perf_counter()
                        table_id_map = (
                            await schema_discovery.process_events_batch(
                                events,
                                session=session,
                            )
                        )
                        t1 = time.perf_counter()
                        _log_batch_phase("schema_discovery", t1 - t0, len(events))

                        for event_obj in events:
                            event_obj.source_table_id = table_id_map.get(
                                id(event_obj)
                            )

                        t2 = time.perf_counter()
                        await _populate_row_identity_batch(session, events)
                        t3 = time.perf_counter()
                        _log_batch_phase(
                            "row_identity", t3 - t2, len(events)
                        )

                        t4 = time.perf_counter()
                        inserted_lookup = await copy_events_batch(
                            session, events, skip_dedup=_SKIP_DEDUP
                        )
                        t5 = time.perf_counter()
                        _log_batch_phase(
                            "copy_events_batch", t5 - t4, len(events)
                        )

                        inserted_keys: set[
                            tuple[str | None, int | None, int | None]
                        ] = set()
                        inserted_events: list[Event] = []
                        for event_obj in events:
                            key = (
                                event_obj.kafka_topic,
                                event_obj.kafka_partition,
                                event_obj.kafka_offset,
                            )
                            inserted_id = inserted_lookup.get(key)
                            if inserted_id is not None:
                                inserted_keys.add(key)
                                event_obj.id = inserted_id
                                inserted_events.append(event_obj)

                        t6 = time.perf_counter()
                        await change_processor.copy_changes_batch(
                            inserted_events,
                            session=session,
                        )
                        t7 = time.perf_counter()
                        _log_batch_phase(
                            "copy_changes_batch", t7 - t6, len(inserted_events)
                        )

                        # Persist checkpoints in the same transaction as the
                        # batch insert — avoids a separate DB round trip.
                        t8 = time.perf_counter()
                        await _persist_checkpoints_in_session(
                            session,
                            inserted_events,
                            consumer_group=consumer_group,
                            broker_kind=broker_kind,
                        )
                        t9 = time.perf_counter()
                        _log_batch_phase(
                            "persist_checkpoints", t9 - t8, len(inserted_events)
                        )

                        return inserted_keys
        except (OperationalError, DBAPIError) as exc:
            wait = base_delay * (2 ** (attempt - 1)) + random.random() * 0.1
            logger.warning(
                "Transient DB error on batch attempt %d/%d: %s. "
                "Retrying in %.2fs",
                attempt,
                max_retries,
                exc,
                wait,
            )
            await asyncio.sleep(wait)
            last_exc = exc
            continue
        except SQLAlchemyError as exc:
            logger.error(
                "Non-retryable DB error when writing batch: %s", exc
            )
            raise

    logger.error(
        "Exhausted DB batch write retries (%d). Raising last exception",
        max_retries,
    )
    if last_exc is None:
        raise RuntimeError("DB batch write retries exhausted")
    raise last_exc
