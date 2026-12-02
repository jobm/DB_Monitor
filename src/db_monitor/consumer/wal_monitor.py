"""PostgreSQL replication slot WAL retention monitoring.

Monitors logical replication slot WAL retention to prevent unbounded
WAL accumulation when a consumer falls behind. Provides helpers to
check slot lag and enforce max_slot_wal_keep_size.
"""

from __future__ import annotations

import logging
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)


async def check_slot_wal_retention(
    session: AsyncSession,
    slot_name: str,
    max_wal_keep_size_mb: int | None = None,
) -> dict[str, Any]:
    """Check a replication slot's WAL retention status.

    Queries pg_replication_slots for the named slot and returns
    information about its position and retained WAL. If
    max_wal_keep_size_mb is provided and the slot has retained more
    WAL than allowed, returns a warning.

    Returns a dict with keys:
        - slot_name, active, restart_lsn, confirmed_flush_lsn,
          unsafe_restart_lsn, wal_retained_bytes, wal_retained_mb,
          exceeds_limit (bool)
    """
    result = await session.execute(
        text(
            """
            SELECT slot_name, active, restart_lsn, confirmed_flush_lsn,
                   unsafe_restart_lsn, wal_status, safe_wal_size
            FROM pg_replication_slots
            WHERE slot_name = :slot_name
            """
        ),
        {"slot_name": slot_name},
    )
    row = result.fetchone()
    if row is None:
        return {
            "slot_name": slot_name,
            "active": False,
            "error": f"Replication slot '{slot_name}' not found",
            "exceeds_limit": False,
        }

    info: dict[str, Any] = {
        "slot_name": row[0],
        "active": row[1],
        "restart_lsn": row[2],
        "confirmed_flush_lsn": row[3],
        "unsafe_restart_lsn": row[4],
        "wal_status": row[5],
        "safe_wal_size": row[6],
        "wal_retained_bytes": None,
        "wal_retained_mb": None,
        "exceeds_limit": False,
    }

    # safe_wal_size is in bytes; compute MB
    if row[6] is not None:
        info["wal_retained_bytes"] = int(row[6])
        info["wal_retained_mb"] = round(int(row[6]) / (1024 * 1024), 2)

    if max_wal_keep_size_mb is not None and info["wal_retained_mb"] is not None:
        info["exceeds_limit"] = info["wal_retained_mb"] > max_wal_keep_size_mb
        if info["exceeds_limit"]:
            logger.warning(
                "Replication slot '%s' has retained %.2f MB of WAL, "
                "exceeding max_slot_wal_keep_size of %d MB",
                slot_name,
                info["wal_retained_mb"],
                max_wal_keep_size_mb,
            )

    return info


async def check_all_slots_wal_retention(
    session: AsyncSession,
    max_wal_keep_size_mb: int | None = None,
) -> list[dict[str, Any]]:
    """Check WAL retention for all replication slots.

    Returns a list of slot info dicts (see check_slot_wal_retention).
    """
    result = await session.execute(
        text(
            """
            SELECT slot_name FROM pg_replication_slots
            """
        )
    )
    slots = [row[0] for row in result.fetchall()]

    infos: list[dict[str, Any]] = []
    for slot_name in slots:
        info = await check_slot_wal_retention(
            session, slot_name, max_wal_keep_size_mb
        )
        infos.append(info)

    return infos
