"""Regression tests for W1-6: PII masking in DLQ persistence and API responses.

Covers:
- raw_payload masked before DLQ persistence (send_to_dlq)
- raw_payload excluded from DLQ list API responses (list_dead_letter_events)
- Recursive masking of Debezium before/after envelopes in DLQ payloads
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from db_monitor.core.models import DeadLetterEvent, Event
from db_monitor.ingestion import pipeline as event_pipeline_module
from db_monitor.ingestion.dlq import _mask_dlq_payload, send_to_dlq
from db_monitor.ingestion.recovery.dlq import list_dead_letter_events


def _make_dead_letter_event(raw_payload: str = '{"id": 1}') -> DeadLetterEvent:
    return DeadLetterEvent(
        id=1,
        service_name="orderdb",
        broker_kind="kafka",
        broker_destination="orderdb.public.orders",
        broker_substream=None,
        broker_position="0",
        kafka_topic="orderdb.public.orders",
        kafka_partition=0,
        kafka_offset=42,
        operation="UPDATE",
        raw_payload=raw_payload,
        error_message="boom",
        is_replayed=False,
        failed_at=datetime.now(timezone.utc),
    )


def _make_kafka_event(raw_payload: str) -> Event:
    return Event(
        event_type="UPDATE",
        event_time=datetime.now(timezone.utc),
        user_id=None,
        service_name="orderdb",
        kafka_topic="orderdb.public.orders",
        kafka_partition=0,
        kafka_offset=1,
        event_data={"id": 1, "password": "secret"},
        raw_payload=raw_payload,
        operation="UPDATE",
    )


# ── _mask_dlq_payload unit tests ───────────────────────────────────


def test_mask_dlq_payload_masks_pii_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_mask_dlq_payload must replace PII fields with ***MASKed***."""
    # Explicitly configure mask fields so the test is hermetic and does not
    # depend on ambient TRANSFORM_MASK_FIELDS (e.g. an empty value loaded
    # from .env via load_dotenv would wipe the defaults).
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", "password,secret,token,credit_card")
    monkeypatch.setattr(
        event_pipeline_module.event_pipeline,
        "config",
        event_pipeline_module.EventPipelineConfig(),
    )
    payload = json.dumps(
        {"id": 1, "password": "secret123", "credit_card": "4111-1111"}
    )
    result = _mask_dlq_payload(payload)
    data = json.loads(result)
    assert data["password"] == "***MASKED***"
    assert data["credit_card"] == "***MASKED***"
    assert data["id"] == 1


def test_mask_dlq_payload_masks_debezium_envelopes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_mask_dlq_payload must recurse into Debezium before/after envelopes."""
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", "password,ssn")
    # Rebuild the pipeline config so it picks up the new env var
    monkeypatch.setattr(
        event_pipeline_module.event_pipeline,
        "config",
        event_pipeline_module.EventPipelineConfig(),
    )
    payload = json.dumps(
        {
            "op": "u",
            "before": {"id": 1, "password": "old-secret"},
            "after": {"id": 1, "password": "new-secret"},
        }
    )
    result = _mask_dlq_payload(payload)
    data = json.loads(result)
    assert data["before"]["password"] == "***MASKED***"
    assert data["after"]["password"] == "***MASKED***"
    assert data["before"]["id"] == 1


def test_mask_dlq_payload_invalid_json_returns_placeholder() -> None:
    """Non-JSON payloads should become a masked placeholder."""
    result = _mask_dlq_payload("not-valid-json{{{")
    assert result == "***MASKED***"


# ── send_to_dlq masking ────────────────────────────────────────────


@pytest.mark.asyncio
async def test_send_to_dlq_masks_raw_payload_before_persist(monkeypatch):
    """send_to_dlq must mask raw_payload before calling _persist_dead_letter_event."""
    # Explicitly configure mask fields so the test is hermetic and does not
    # depend on ambient TRANSFORM_MASK_FIELDS (e.g. an empty value loaded
    # from .env via load_dotenv would wipe the defaults).
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", "password,secret,token,credit_card")
    monkeypatch.setattr(
        event_pipeline_module.event_pipeline,
        "config",
        event_pipeline_module.EventPipelineConfig(),
    )
    captured: dict[str, object] = {}

    async def fake_persist(
        event, raw_payload, error, broker_kind="kafka", session_factory=None
    ):
        captured["raw_payload"] = raw_payload
        captured["error"] = error
        return 1

    async def fake_refresh(*args, **kwargs):
        return 0

    monkeypatch.setattr(
        "db_monitor.ingestion.dlq._persist_dead_letter_event", fake_persist
    )
    monkeypatch.setattr(
        "db_monitor.ingestion.dlq.refresh_dead_letter_backlog_metric",
        fake_refresh,
    )

    event = _make_kafka_event(
        json.dumps({"id": 1, "password": "secret123"})
    )

    await send_to_dlq(
        dlq_publisher=None,
        event=event,
        error="test error",
        broker_kind="kafka",
    )

    persisted_payload = json.loads(captured["raw_payload"])
    assert persisted_payload["password"] == "***MASKED***"
    assert persisted_payload["id"] == 1
    assert captured["error"] == "test error"


# ── list_dead_letter_events excludes raw_payload ───────────────────


@pytest.mark.asyncio
async def test_list_dead_letter_events_excludes_raw_payload(monkeypatch):
    """list_dead_letter_events must not return raw_payload in results."""
    event = _make_dead_letter_event(
        raw_payload='{"id": 1, "password": "should-not-leak"}'
    )

    mock_result = MagicMock()
    mock_result.scalars.return_value.all.return_value = [event]

    mock_session = AsyncMock()
    mock_session.execute.return_value = mock_result

    mock_session_factory = MagicMock()
    mock_session_factory.return_value.__aenter__.return_value = mock_session

    monkeypatch.setattr(
        "db_monitor.ingestion.recovery.dlq.AsyncSessionLocal",
        mock_session_factory,
    )

    results = await list_dead_letter_events(
        session_factory=mock_session_factory
    )

    assert len(results) == 1
    assert "raw_payload" not in results[0]
    assert results[0]["id"] == 1
    assert results[0]["service_name"] == "orderdb"
