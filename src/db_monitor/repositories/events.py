"""Repository helpers for Kafka event read queries."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import and_, func, or_, select

from db_monitor.core.models import Event


@dataclass(slots=True)
class EventQueryFilters:
    """Supported filters for event listing queries."""

    service_name: str | None = None
    source_table_id: int | None = None
    row_identity: dict[str, Any] | None = None
    event_type: str | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None
    search_term: str | None = None


class EventsRepository:
    """Read-model repository for event endpoints."""

    def __init__(self, session_factory):
        """Initialize with a SQLAlchemy async session factory."""
        self._session_factory = session_factory

    async def list_events(
        self,
        *,
        filters: EventQueryFilters,
        limit: int,
        offset: int,
        cursor_id: int | None = None,
        cursor_time: datetime | None = None,
        include_total: bool = True,
    ) -> tuple[list[Event], int | None]:
        """Return paginated events for filters.

        Uses keyset pagination ``(capture_time DESC, id DESC)`` when
        both ``cursor_time`` and ``cursor_id`` are provided.  Falls
        back to offset pagination otherwise.
        """
        async with self._session_factory() as session:
            query = select(Event).order_by(
                Event.capture_time.desc(),
                Event.id.desc(),
            )
            query = self._apply_filters(query, filters)

            keyset = cursor_time is not None and cursor_id is not None
            if keyset:
                query = query.where(
                    or_(
                        Event.capture_time < cursor_time,
                        and_(
                            Event.capture_time == cursor_time,
                            Event.id < cursor_id,
                        ),
                    )
                )
            elif cursor_id is not None:
                # Backward-compat: id-only cursor
                query = query.where(Event.id < cursor_id)

            total: int | None = None
            if include_total and not keyset and cursor_id is None:
                count_query = select(func.count()).select_from(
                    query.subquery()
                )
                total_result = await session.execute(count_query)
                total = int(total_result.scalar() or 0)

            effective_offset = (
                0 if (keyset or cursor_id is not None) else offset
            )
            result = await session.execute(
                query.limit(limit).offset(effective_offset)
            )
            events = result.scalars().all()
            return events, total

    async def event_stats(
        self,
        tenant_filter: str | None = None,
    ) -> dict[str, object]:
        """Return aggregate statistics for monitored events.

        When ``tenant_filter`` is set, all statistics are scoped to
        that tenant's ``service_name``, preventing cross-tenant data
        leakage through the stats endpoint.
        """
        async with self._session_factory() as session:
            # Build base filtered query when a tenant filter is active
            base_filter = None
            if tenant_filter:
                base_filter = Event.service_name == tenant_filter

            by_service_query = select(
                Event.service_name,
                func.count(Event.id),
            ).group_by(Event.service_name)
            by_type_query = select(
                Event.event_type,
                func.count(Event.id),
            ).group_by(Event.event_type)
            by_operation_query = select(
                Event.operation,
                func.count(Event.id),
            ).group_by(Event.operation)
            total_query = select(func.count(Event.id))

            if base_filter is not None:
                by_service_query = by_service_query.where(base_filter)
                by_type_query = by_type_query.where(base_filter)
                by_operation_query = by_operation_query.where(base_filter)
                total_query = total_query.where(base_filter)

            by_service = await session.execute(by_service_query)
            by_type = await session.execute(by_type_query)
            by_operation = await session.execute(by_operation_query)
            total = await session.execute(total_query)

        return {
            "total_events": total.scalar(),
            "by_service": {
                row[0] or "unknown": row[1]
                for row in by_service.fetchall()
            },
            "by_type": {
                row[0] or "unknown": row[1] for row in by_type.fetchall()
            },
            "by_operation": {
                row[0] or "unknown": row[1]
                for row in by_operation.fetchall()
            },
        }

    @staticmethod
    def _apply_filters(query, filters: EventQueryFilters):
        """Apply configured list filters to a SQLAlchemy query."""
        if filters.service_name:
            query = query.where(
                Event.service_name == filters.service_name
            )
        if filters.source_table_id:
            query = query.where(
                Event.source_table_id == filters.source_table_id
            )
        if filters.row_identity is not None:
            query = query.where(
                Event.row_identity == filters.row_identity
            )
        if filters.event_type:
            query = query.where(Event.event_type == filters.event_type)
        if filters.start_time is not None:
            query = query.where(Event.event_time >= filters.start_time)
        if filters.end_time is not None:
            query = query.where(Event.event_time <= filters.end_time)
        if filters.search_term:
            query = query.where(
                Event.raw_payload.ilike(f"%{filters.search_term}%")
            )
        return query
