"""Canonical ASGI application module.

This module creates the DB Monitor FastAPI application and exposes the
``app`` ASGI instance for runtime servers and deployment commands.
"""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import Depends, FastAPI, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from db_monitor.app_factory import create_application
from db_monitor.routes import router
from db_monitor.audit_log import AuditLogEntry, audit_log_writer
from db_monitor.auth import authenticate_credentials, require_viewer_role
from db_monitor.core.config import settings
from db_monitor.extensions import engine
from db_monitor.lifecycle_manager import lifecycle_manager
from db_monitor.consumer import consumer_task
from db_monitor.consumer.wal_monitor import (
    parse_max_slot_wal_keep_size,
    wal_retention_monitor_task,
)
from db_monitor.schema import schema_cache_backplane
from db_monitor.lifespan import managed_lifespan
from db_monitor.metrics import (
    api_request_duration_seconds,
    failed_auth_attempts_total,
)
from db_monitor.retention import (
    partition_maintenance_task,
    retention_cleanup_task,
)
from db_monitor.tracing import current_trace_context, initialize_tracing
from db_monitor.ws_manager import ws_manager

__all__ = ["app"]


class StructuredFormatter(logging.Formatter):
    def format(self, record):  # noqa: PLR0201
        log_data = {
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        log_data.update(current_trace_context())
        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_data)


handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(StructuredFormatter())
logging.basicConfig(level=logging.INFO, handlers=[handler])
logger = logging.getLogger(__name__)


def _configure_tracing(app: FastAPI) -> None:
    """Initialize optional distributed tracing for the app."""
    if not settings.observability.otel_tracing_enabled:
        logger.debug(
            "OpenTelemetry tracing disabled - "
            "set OTEL_TRACING_ENABLED=true to enable"
        )
        return

    initialize_tracing(
        app=app,
        engine=engine,
        service_name=settings.observability.otel_service_name,
        exporter=settings.observability.otel_exporter,
        otlp_endpoint=settings.observability.otel_exporter_otlp_endpoint,
        otlp_headers=settings.observability.otel_exporter_otlp_headers,
    )


def _credential_type(
    api_key_header_value: str | None,
    authorization_header_value: str | None,
    session_token: str | None = None,
) -> str | None:
    """Return the presented credential type, if any."""
    if session_token:
        return "session_token"
    if authorization_header_value:
        scheme, _, token = authorization_header_value.partition(" ")
        if scheme.lower() == "bearer" and token:
            return "bearer"
    if api_key_header_value:
        return "api_key"
    return None


def _build_wal_retention_task() -> Callable[[], Awaitable[None]] | None:
    """Return the WAL monitor task when a retention limit is configured."""
    if not settings.max_slot_wal_keep_size:
        return None
    limit_mb = parse_max_slot_wal_keep_size(settings.max_slot_wal_keep_size)
    return lambda: wal_retention_monitor_task(
        interval_seconds=settings.wal_monitor_interval_seconds,
        max_wal_keep_size_mb=limit_mb,
    )


@asynccontextmanager
async def lifespan_manager(app: FastAPI):
    async with managed_lifespan(
        app,
        lifecycle_manager=lifecycle_manager,
        audit_log_writer=audit_log_writer,
        schema_cache_backplane=schema_cache_backplane,
        ws_manager=ws_manager,
        broker_clusters=settings.broker.broker_clusters,
        consumer_task=consumer_task,
        retention_cleanup_task=retention_cleanup_task,
        partition_maintenance_task=partition_maintenance_task,
        retention_cleanup_enabled=settings.retention.cleanup_enabled,
        dlq_enabled=settings.broker.dlq_enabled,
        batch_enabled=settings.broker.batch_enabled,
        batch_size=settings.broker.batch_size,
        logger=logger,
        service_role=settings.service_role,
        wal_retention_task=_build_wal_retention_task(),
    ):
        yield


app = create_application(
    title="DB Monitor",
    description="Database Change Data Capture Monitoring System",
    version="1.0.0",
    lifespan=lifespan_manager,
)

_configure_tracing(app)

app.include_router(router)


@app.get(
    "/metrics",
    dependencies=[Depends(require_viewer_role)],
)
async def metrics():
    """Prometheus metrics endpoint (requires viewer role or above)."""
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


_client_id_counter = 0


@app.websocket("/ws/events")
async def ws_events(
    websocket: WebSocket,
    session_token: str | None = Query(default=None),
):
    global _client_id_counter
    _client_id_counter += 1
    client_id = _client_id_counter

    # Prefer session token from WebSocket subprotocol header
    # (Sec-WebSocket-Protocol: dbm.session,<token>) over query string
    # (?session_token=...) to avoid leaking tokens in URL logs.
    subprotocol_header = websocket.headers.get("sec-websocket-protocol", "")
    subprotocol_token: str | None = None
    parts = [p.strip() for p in subprotocol_header.split(",")]
    if "dbm.session" in parts and len(parts) > 1:
        # The token is the part immediately after "dbm.session"
        idx = parts.index("dbm.session")
        if idx + 1 < len(parts):
            subprotocol_token = parts[idx + 1]

    effective_session_token = subprotocol_token or session_token

    credential_type = _credential_type(
        websocket.headers.get("x-api-key"),
        websocket.headers.get("authorization"),
        effective_session_token,
    )
    api_key_record = await authenticate_credentials(
        api_key_header_value=websocket.headers.get("x-api-key"),
        authorization_header_value=websocket.headers.get("authorization"),
        session_token=effective_session_token,
        expected_token_type="ws" if effective_session_token else "access",
    )
    if not api_key_record:
        if credential_type:
            failed_auth_attempts_total.labels(
                surface="websocket",
                credential_type=credential_type,
            ).inc()
        await websocket.close(code=4001, reason="Invalid API key")
        return

    if api_key_record.role != "admin" and not api_key_record.tenant_id:
        await websocket.close(
            code=4003,
            reason="Tenant scope required",
        )
        return

    await ws_manager.connect(
        websocket,
        client_id,
        tenant_id=api_key_record.tenant_id,
    )
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        await ws_manager.disconnect(client_id)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    """Structured logging for HTTP requests and database API Audit Logging."""
    start_time = datetime.utcnow()

    api_key_record = await authenticate_credentials(
        api_key_header_value=request.headers.get("x-api-key"),
        authorization_header_value=request.headers.get("authorization"),
    )
    credential_type = _credential_type(
        request.headers.get("x-api-key"),
        request.headers.get("authorization"),
    )
    if api_key_record is None and credential_type:
        failed_auth_attempts_total.labels(
            surface="http",
            credential_type=credential_type,
        ).inc()

    response = await call_next(request)
    duration = (datetime.utcnow() - start_time).total_seconds()

    api_request_duration_seconds.labels(
        endpoint=request.url.path, method=request.method
    ).observe(duration)

    await audit_log_writer.enqueue(
        AuditLogEntry(
            api_key_id=api_key_record.id if api_key_record else None,
            endpoint=request.url.path,
            method=request.method,
            status_code=response.status_code,
            ip_address=request.client.host if request.client else None,
        )
    )

    # Standard STDOUT log
    logger.info(
        "HTTP request",
        extra={
            "method": request.method,
            "path": request.url.path,
            "status_code": response.status_code,
            "duration_seconds": duration,
            "api_key_owner": api_key_record.owner_name
            if api_key_record
            else "anonymous",
        },
    )
    return response
