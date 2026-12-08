"""PostgreSQL COPY-based bulk insertion for derived column changes."""

from __future__ import annotations

from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from db_monitor.core.models import ColumnChange
from db_monitor.ingestion.pg_copy import asyncpg_connection, jsonb

_STAGING_TABLE = "column_changes_batch_staging"

_CHANGE_COLUMNS: tuple[str, ...] = (
    "event_id",
    "table_id",
    "column_id",
    "operation",
    "row_identity",
    "old_value",
    "new_value",
    "changed_at",
)

_CREATE_STAGING_SQL = f"""
CREATE TEMP TABLE IF NOT EXISTS {_STAGING_TABLE} (
    event_id integer,
    table_id integer,
    column_id integer,
    operation text,
    row_identity jsonb,
    old_value jsonb,
    new_value jsonb,
    changed_at timestamptz
)
"""

_TRUNCATE_STAGING_SQL = f"TRUNCATE TABLE {_STAGING_TABLE}"

_INSERT_FROM_STAGING_SQL = f"""
INSERT INTO column_changes ({", ".join(_CHANGE_COLUMNS)})
SELECT {", ".join(_CHANGE_COLUMNS)}
FROM {_STAGING_TABLE}
"""


def _change_record(change: ColumnChange) -> tuple[Any, ...]:
    """Flatten one change row into staging-column order."""
    return (
        change.event_id,
        change.table_id,
        change.column_id,
        change.operation,
        jsonb(change.row_identity),
        jsonb(change.old_value),
        jsonb(change.new_value),
        change.changed_at,
    )


async def copy_column_changes(
    session: AsyncSession,
    changes: list[ColumnChange],
) -> None:
    """COPY derived ``column_changes`` rows and insert them in one statement.

    The staging table is created with ``IF NOT EXISTS`` and truncated between
    batches, avoiding the ``ON COMMIT DROP`` recreation overhead. All SQL is
    executed through the raw asyncpg connection to bypass SQLAlchemy text()
    compilation overhead per statement.
    """
    if not changes:
        return

    records = [_change_record(change) for change in changes]
    driver_connection = await asyncpg_connection(session)

    # Create and truncate as separate statements (asyncpg executes one
    # statement per call). Temp table persists across transactions within a
    # session (no ON COMMIT DROP).
    await driver_connection.execute(_CREATE_STAGING_SQL)
    await driver_connection.execute(_TRUNCATE_STAGING_SQL)

    await driver_connection.copy_records_to_table(
        _STAGING_TABLE,
        records=records,
        columns=list(_CHANGE_COLUMNS),
    )

    await driver_connection.execute(_INSERT_FROM_STAGING_SQL)
