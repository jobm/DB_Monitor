"""PostgreSQL COPY-based bulk insertion for event batches.

The consumer writes events one batch per transaction. A multi-row
``INSERT ... ON CONFLICT`` still serializes every row through the extended
query protocol, which dominated the batch write at ~100 events. This module
streams the batch with ``COPY`` into a per-transaction staging table and then
performs a single ``INSERT ... SELECT ... ON CONFLICT DO NOTHING`` so
duplicate Kafka positions are still skipped and inserted ids are returned.

The staging table is created with ``IF NOT EXISTS`` and truncated between
batches so it is reused across transactions without being dropped and
recreated each time.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from db_monitor.core.models import Event
from db_monitor.ingestion.pg_copy import asyncpg_connection, jsonb

logger = logging.getLogger(__name__)

_LOG_COPY_PHASES = os.getenv("LOG_COPY_PHASES", "false").lower() == "true"


def _log_copy_phase(phase: str, duration: float, count: int = 0) -> None:
    """Log a copy sub-phase duration for throughput analysis."""
    if _LOG_COPY_PHASES:
        count_str = f" ({count} events)" if count else ""
        logger.info(
            "COPY_PHASE phase=%s duration_ms=%.1f%s",
            phase,
            duration * 1000,
            count_str,
        )

EventKey = tuple[str | None, int | None, int | None]

_STAGING_TABLE = "events_batch_staging"

_EVENT_COLUMNS: tuple[str, ...] = (
    "event_type",
    "event_time",
    "user_id",
    "service_name",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "source_table_id",
    "operation",
    "row_identity",
    "event_data",
    "raw_payload",
    "capture_time",
    "ingested_at",
)

# Staging columns are deliberately nullable and defaultless: the batch always
# supplies every value, and avoiding ``LIKE events`` keeps the sequence
# attached to ``events.id`` from being advanced by staging rows.
#
# The temp table persists across transactions within a session (no
# ``ON COMMIT DROP``) so it is reused across batches. It is truncated between
# batches instead of being dropped and recreated, avoiding the ~94ms
# recreate overhead per batch.
#
# All SQL is executed through the raw asyncpg connection to bypass SQLAlchemy
# text() compilation overhead per statement.
_CREATE_STAGING_SQL = f"""
CREATE TEMP TABLE IF NOT EXISTS {_STAGING_TABLE} (
    event_type text,
    event_time timestamptz,
    user_id text,
    service_name text,
    kafka_topic text,
    kafka_partition integer,
    kafka_offset bigint,
    source_table_id integer,
    operation text,
    row_identity jsonb,
    event_data jsonb,
    raw_payload text,
    capture_time timestamptz,
    ingested_at timestamptz
)
"""

_TRUNCATE_STAGING_SQL = f"TRUNCATE TABLE {_STAGING_TABLE}"

_INSERT_FROM_STAGING_SQL = f"""
INSERT INTO events ({", ".join(_EVENT_COLUMNS)})
SELECT {", ".join(_EVENT_COLUMNS)}
FROM {_STAGING_TABLE}
ON CONFLICT (kafka_topic, kafka_partition, kafka_offset, capture_time)
DO NOTHING
RETURNING id, kafka_topic, kafka_partition, kafka_offset, capture_time
"""


def _event_record(event_obj: Event, now: datetime) -> tuple[Any, ...]:
    """Flatten one event into staging-column order."""
    return (
        event_obj.event_type,
        event_obj.event_time,
        event_obj.user_id,
        event_obj.service_name,
        event_obj.kafka_topic,
        event_obj.kafka_partition,
        event_obj.kafka_offset,
        event_obj.source_table_id,
        event_obj.operation,
        jsonb(event_obj.row_identity),
        jsonb(event_obj.event_data),
        event_obj.raw_payload,
        (
            event_obj.event_time
            if event_obj.event_time is not None
            else now
        ),
        now,
    )


async def copy_events_batch(
    session: AsyncSession,
    events: list[Event],
) -> dict[EventKey, int | None]:
    """COPY ``events`` into staging and insert the batch with deduplication.

    Returns a mapping of Kafka position to the id of each newly inserted
    event. Positions already present in ``events`` are absent from the
    result, matching ``ON CONFLICT DO NOTHING`` semantics.

    All SQL (CREATE, TRUNCATE, COPY, INSERT...SELECT) runs through the raw
    asyncpg connection to avoid SQLAlchemy per-statement overhead.
    """
    if not events:
        return {}

    t0 = time.perf_counter()
    now = datetime.now(timezone.utc)
    records = [_event_record(event_obj, now) for event_obj in events]
    t1 = time.perf_counter()
    _log_copy_phase("build_records", t1 - t0, len(events))

    driver_connection = await asyncpg_connection(session)
    t2 = time.perf_counter()
    _log_copy_phase("get_connection", t2 - t1, len(events))

    # Create + truncate as separate statements; temp table persists across
    # transactions within a session (no ON COMMIT DROP).
    await driver_connection.execute(_CREATE_STAGING_SQL)
    t_create = time.perf_counter()
    _log_copy_phase("create_staging", t_create - t2, len(events))

    await driver_connection.execute(_TRUNCATE_STAGING_SQL)
    t3 = time.perf_counter()
    _log_copy_phase("truncate_staging", t3 - t_create, len(events))

    await driver_connection.copy_records_to_table(
        _STAGING_TABLE,
        records=records,
        columns=list(_EVENT_COLUMNS),
    )
    t4 = time.perf_counter()
    _log_copy_phase("copy_records", t4 - t3, len(events))

    rows = await driver_connection.fetch(_INSERT_FROM_STAGING_SQL)
    t5 = time.perf_counter()
    _log_copy_phase("insert_from_staging", t5 - t4, len(rows))

    inserted: dict[EventKey, int | None] = {}
    for row in rows:
        inserted[
            (row["kafka_topic"], row["kafka_partition"], row["kafka_offset"])
        ] = row["id"]
    return inserted
