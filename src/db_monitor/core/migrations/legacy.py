"""Legacy migration helpers for backward-compatible upgrades."""

from __future__ import annotations

import logging
from typing import Any

from db_monitor.core.models import Event
from sqlalchemy import text

logger = logging.getLogger(__name__)


async def ensure_event_ingestion_columns(session_factory: Any) -> None:
    """Backward-compatible helper for targeted legacy ingestion upgrades."""

    statements = [
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS kafka_topic VARCHAR(256)",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS kafka_partition INTEGER",
        "ALTER TABLE events ADD COLUMN IF NOT EXISTS kafka_offset BIGINT",
        (
            "CREATE UNIQUE INDEX IF NOT EXISTS ux_events_kafka_position "
            "ON events (kafka_topic, kafka_partition, kafka_offset)"
        ),
    ]

    async with session_factory() as session:
        for statement in statements:
            await session.execute(text(statement))
        await session.commit()
