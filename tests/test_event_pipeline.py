from __future__ import annotations

import json
from datetime import datetime, timezone
from types import ModuleType

import pytest

from db_monitor.ingestion import pipeline as event_pipeline_module
from db_monitor.core.models import KafkaEvent


def _make_event(event_data: dict) -> KafkaEvent:
    """Build a minimal event object for pipeline tests."""
    return KafkaEvent(
        event_type="UPDATE",
        event_time=datetime.now(timezone.utc),
        user_id=None,
        service_name="orderdb",
        kafka_topic="orderdb.public.orders",
        kafka_partition=0,
        kafka_offset=1,
        event_data=event_data,
        raw_payload="{}",
        operation="UPDATE",
    )


def test_transform_runs_custom_processors_before_masking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Derived fields from a processor should persist through masking."""
    processor_module = ModuleType("test_custom_event_processors")

    def derive_summary(event: KafkaEvent) -> KafkaEvent:
        payload = event.event_data.setdefault("payload", {})
        after = payload.setdefault("after", {})
        after["summary"] = f"order-{after.get('id')}"
        return event

    processor_module.derive_summary = derive_summary
    monkeypatch.setitem(
        __import__("sys").modules,
        "test_custom_event_processors",
        processor_module,
    )
    monkeypatch.setenv(
        "CUSTOM_EVENT_PROCESSORS",
        "test_custom_event_processors:derive_summary",
    )
    monkeypatch.setenv(
        "ALLOWED_CUSTOM_PROCESSORS",
        "test_custom_event_processors:derive_summary",
    )
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", "password")

    pipeline = event_pipeline_module.EventPipeline(
        event_pipeline_module.EventPipelineConfig()
    )
    event = _make_event(
        {"payload": {"after": {"id": 42, "password": "secret"}}}
    )

    transformed = pipeline.transform(event)

    assert transformed.event_data["payload"]["after"]["summary"] == "order-42"
    assert (
        transformed.event_data["payload"]["after"]["password"]
        == "***MASKED***"
    )


def test_config_rejects_invalid_custom_processor_reference(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Misconfigured processor paths should fail with actionable guidance."""
    monkeypatch.setenv("CUSTOM_EVENT_PROCESSORS", "missing_processor")

    with pytest.raises(
        ValueError,
        match="CUSTOM_EVENT_PROCESSORS.*module:function.*module.function",
    ):
        event_pipeline_module.EventPipelineConfig()


def test_should_process_matches_schema_qualified_tables() -> None:
    config = event_pipeline_module.EventPipelineConfig()
    config.allowed_tables = ["inventory.sales.orders"]
    pipeline = event_pipeline_module.EventPipeline(config)
    event = _make_event(
        {
            "source": {
                "db": "inventory",
                "schema": "sales",
                "table": "orders",
            },
            "after": {"id": 42},
        }
    )

    assert pipeline.should_process(event) is True


def test_should_process_matches_collection_sources() -> None:
    config = event_pipeline_module.EventPipelineConfig()
    config.allowed_tables = ["inventory.orders"]
    pipeline = event_pipeline_module.EventPipeline(config)
    event = _make_event(
        {
            "source": {
                "db": "inventory",
                "collection": "orders",
            },
            "after": {"_id": 42},
        }
    )

    assert pipeline.should_process(event) is True


def test_transform_masks_raw_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    """transform() must mask PII fields in raw_payload, not just event_data."""
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", "password,credit_card")
    pipeline = event_pipeline_module.EventPipeline(
        event_pipeline_module.EventPipelineConfig()
    )
    event = _make_event(
        {"id": 1, "password": "secret123"},
    )
    event.raw_payload = json.dumps(
        {"id": 1, "password": "secret123", "credit_card": "4111-1111"}
    )

    transformed = pipeline.transform(event)

    assert transformed.event_data["password"] == "***MASKED***"
    masked_payload = json.loads(transformed.raw_payload)
    assert masked_payload["password"] == "***MASKED***"
    assert masked_payload["credit_card"] == "***MASKED***"
    assert masked_payload["id"] == 1


def test_transform_masks_debezium_before_after_envelopes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recursive masking must reach Debezium before/after envelopes."""
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", "password,ssn")
    pipeline = event_pipeline_module.EventPipeline(
        event_pipeline_module.EventPipelineConfig()
    )
    event = _make_event(
        {
            "op": "u",
            "source": {"db": "orderdb", "table": "orders"},
            "before": {"id": 1, "password": "old-secret", "ssn": "123-45-6789"},
            "after": {"id": 1, "password": "new-secret", "ssn": "987-65-4321"},
        }
    )
    event.raw_payload = json.dumps(event.event_data)

    transformed = pipeline.transform(event)

    after = transformed.event_data["after"]
    before = transformed.event_data["before"]
    assert after["password"] == "***MASKED***"
    assert after["ssn"] == "***MASKED***"
    assert before["password"] == "***MASKED***"
    assert before["ssn"] == "***MASKED***"
    assert after["id"] == 1
    assert before["id"] == 1


def test_transform_masks_raw_payload_nested_lists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Masking must recurse into lists of objects within raw_payload."""
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", "token")
    pipeline = event_pipeline_module.EventPipeline(
        event_pipeline_module.EventPipelineConfig()
    )
    items_data = [
        {"id": 1, "token": "abc-123"},
        {"id": 2, "token": "def-456"},
    ]
    event = _make_event({"items": items_data})
    event.raw_payload = json.dumps({"items": items_data})

    transformed = pipeline.transform(event)

    items = transformed.event_data["items"]
    assert items[0]["token"] == "***MASKED***"
    assert items[1]["token"] == "***MASKED***"
    masked_payload = json.loads(transformed.raw_payload)
    assert masked_payload["items"][0]["token"] == "***MASKED***"
    assert masked_payload["items"][1]["token"] == "***MASKED***"


def test_transform_masks_invalid_json_raw_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-JSON raw_payload should be replaced with a masked placeholder."""
    monkeypatch.setenv("TRANSFORM_MASK_FIELDS", "password")
    pipeline = event_pipeline_module.EventPipeline(
        event_pipeline_module.EventPipelineConfig()
    )
    event = _make_event({"id": 1})
    event.raw_payload = "not-valid-json{{{"

    transformed = pipeline.transform(event)

    assert transformed.raw_payload == "***MASKED***"
