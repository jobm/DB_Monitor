"""PostgreSQL replication slot WAL retention monitoring.

Monitors logical replication slot WAL retention to prevent unbounded
WAL accumulation when a consumer falls behind. Provides helpers to
check slot lag and enforce max_slot_wal_keep_size.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
from collections.abc import Callable
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

_SIZE_PATTERN = re.compile(r"^\s*(-?\d+)\s*([KMGTP]?B?)\s*$", re.IGNORECASE)
_SIZE_UNIT_TO_MB = {
    "": 1,  # PostgreSQL treats a unitless max_slot_wal_keep_size as MB.
    "B": 1 / (1024 * 1024),
    "KB": 1 / 1024,
    "K": 1 / 1024,
    "MB": 1,
    "M": 1,
    "GB": 1024,
    "G": 1024,
    "TB": 1024 * 1024,
    "T": 1024 * 1024,
    "PB": 1024 * 1024 * 1024,
    "P": 1024 * 1024 * 1024,
}


def parse_max_slot_wal_keep_size(value: str | None) -> int | None:
    """Parse ``MAX_SLOT_WAL_KEEP_SIZE`` into megabytes.

    Accepts PostgreSQL size syntax (``512MB``, ``10GB``) as well as a bare
    number, which PostgreSQL interprets as megabytes. ``-1`` disables the
    limit and maps to ``None``.
    """
    if value is None or not value.strip():
        return None
    match = _SIZE_PATTERN.match(value)
    if match is None:
        raise ValueError(
            f"Invalid MAX_SLOT_WAL_KEEP_SIZE={value!r}. "
            "Use a size such as '512MB' or '10GB'."
        )
    amount = int(match.group(1))
    if amount < 0:
        return None
    unit = (match.group(2) or "").upper()
    megabytes = amount * _SIZE_UNIT_TO_MB[unit]
    if megabytes <= 0:
        return 0
    return max(1, math.ceil(megabytes))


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


async def wal_retention_monitor_task(
    session_factory: Callable[[], Any] | None = None,
    interval_seconds: float = 300.0,
    max_wal_keep_size_mb: int | None = None,
) -> None:
    """Periodically inspect replication slots and warn on retained WAL.

    The session factory resolves to ``AsyncSessionLocal`` at call time so this
    module stays importable when no database URL is configured. Deployments
    whose replication slots live on a source database should point this task
    at a session bound to that database.
    """
    if session_factory is None:
        from db_monitor.extensions import AsyncSessionLocal

        session_factory = AsyncSessionLocal
    if session_factory is None:
        logger.warning(
            "WAL retention monitor disabled: no database session factory"
        )
        return

    logger.info(
        "WAL retention monitor started (interval=%ss, limit=%s MB)",
        interval_seconds,
        max_wal_keep_size_mb,
    )

    while True:
        try:
            async with session_factory() as session:
                await check_all_slots_wal_retention(
                    session, max_wal_keep_size_mb
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("WAL retention check failed")

        await asyncio.sleep(interval_seconds)

