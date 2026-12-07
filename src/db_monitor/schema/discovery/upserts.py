"""Standalone upsert operations for schema discovery — tables and columns."""

from __future__ import annotations

from typing import Any, cast

from db_monitor.core.models import MonitoredColumn, MonitoredTable
from sqlalchemy.dialects.postgresql import insert as pg_insert


async def upsert_table(
    session,
    service_name: str,
    database_name: str,
    table_name: str,
    topic_name: str,
) -> int:
    """Insert a monitored table and return its ID.

    Uses ``ON CONFLICT DO NOTHING`` to avoid exclusive index locks taken
    by ``DO UPDATE`` upserts, which deadlock when multiple workers
    concurrently upsert shared ``MonitoredTable`` rows.  If the row
    already exists, a subsequent SELECT fetches its ID.
    """
    stmt = (
        pg_insert(MonitoredTable)
        .values(
            service_name=service_name,
            database_name=database_name,
            table_name=table_name,
            topic_name=topic_name,
            is_active=True,
        )
        .on_conflict_do_nothing(
            index_elements=["service_name", "database_name", "table_name"],
        )
        .returning(MonitoredTable.id)
    )
    result = await session.execute(stmt)
    table_id = cast(int | None, result.scalar_one_or_none())
    if table_id is not None:
        return table_id

    # Row already existed — fetch its ID.
    from sqlalchemy import select

    sel = select(MonitoredTable.id).where(
        MonitoredTable.service_name == service_name,
        MonitoredTable.database_name == database_name,
        MonitoredTable.table_name == table_name,
    )
    result = await session.execute(sel)
    table_id = result.scalar_one()
    return int(table_id)  # type: ignore[no-any-return]


async def upsert_columns(
    session,
    table_id: int,
    column_definitions: list[dict[str, Any]],
) -> None:
    """Insert columns from Debezium schema or inferred row payloads.

    Uses ``ON CONFLICT DO NOTHING`` to avoid exclusive index locks taken
    by ``DO UPDATE`` upserts, which deadlock when multiple workers
    concurrently upsert shared ``MonitoredColumn`` rows.
    """
    if not column_definitions:
        return

    insert_stmt = pg_insert(MonitoredColumn).values(
        [
            {**column, "table_id": table_id}
            for column in column_definitions
        ]
    )
    stmt = insert_stmt.on_conflict_do_nothing(
        index_elements=["table_id", "column_name"],
    )
    await session.execute(stmt)
