"""Regression tests for W2-11: Allowlist custom event processors.

Verifies that only processors listed in ALLOWED_CUSTOM_PROCESSORS can
be loaded via CUSTOM_EVENT_PROCESSORS; arbitrary imports are rejected.
"""

from __future__ import annotations

from types import ModuleType

import pytest

from db_monitor.ingestion import pipeline as event_pipeline_module


def test_processor_not_in_allowlist_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A processor not listed in ALLOWED_CUSTOM_PROCESSORS is rejected."""
    monkeypatch.setenv("CUSTOM_EVENT_PROCESSORS", "my_module:processor")
    monkeypatch.setenv(
        "ALLOWED_CUSTOM_PROCESSORS", "other_module:processor"
    )

    with pytest.raises(
        ValueError,
        match="not in allowlist",
    ):
        event_pipeline_module.EventPipelineConfig()


def test_processor_in_allowlist_accepted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A processor listed in ALLOWED_CUSTOM_PROCESSORS is loaded."""
    # Create a fake module in sys.modules so import succeeds
    processor_module = ModuleType("test_allowed_processor")

    def my_processor(event):
        return event

    processor_module.my_processor = my_processor
    monkeypatch.setitem(
        __import__("sys").modules,
        "test_allowed_processor",
        processor_module,
    )

    monkeypatch.setenv(
        "CUSTOM_EVENT_PROCESSORS",
        "test_allowed_processor:my_processor",
    )
    monkeypatch.setenv(
        "ALLOWED_CUSTOM_PROCESSORS",
        "test_allowed_processor:my_processor",
    )

    config = event_pipeline_module.EventPipelineConfig()

    assert len(config.custom_processors) == 1
    assert config.custom_processors[0] is my_processor


def test_no_allowlist_rejects_all_processors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With ALLOWED_CUSTOM_PROCESSORS unset, no custom processors allowed."""
    processor_module = ModuleType("test_any_processor")

    def any_processor(event):
        return event

    processor_module.any_processor = any_processor
    monkeypatch.setitem(
        __import__("sys").modules,
        "test_any_processor",
        processor_module,
    )

    monkeypatch.setenv(
        "CUSTOM_EVENT_PROCESSORS", "test_any_processor:any_processor"
    )
    monkeypatch.delenv("ALLOWED_CUSTOM_PROCESSORS", raising=False)

    # Empty allowlist means no processors allowed
    with pytest.raises(ValueError, match="not in allowlist"):
        event_pipeline_module.EventPipelineConfig()


def test_empty_custom_processors_with_allowlist_ok(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No CUSTOM_EVENT_PROCESSORS with allowlist set is fine."""
    monkeypatch.delenv("CUSTOM_EVENT_PROCESSORS", raising=False)
    monkeypatch.setenv(
        "ALLOWED_CUSTOM_PROCESSORS", "some_module:processor"
    )
    config = event_pipeline_module.EventPipelineConfig()
    assert config.custom_processors == []


def test_multiple_processors_partial_allowlist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-allowlisted processor is rejected even alongside valid ones."""
    # Create a fake module so mod_a:fn_a passes allowlist + import
    processor_module = ModuleType("mod_a")

    def fn_a(event):
        return event

    processor_module.fn_a = fn_a
    monkeypatch.setitem(__import__("sys").modules, "mod_a", processor_module)

    monkeypatch.setenv(
        "CUSTOM_EVENT_PROCESSORS", "mod_a:fn_a,mod_b:fn_b"
    )
    monkeypatch.setenv("ALLOWED_CUSTOM_PROCESSORS", "mod_a:fn_a")

    # mod_b:fn_b is not in the allowlist, so it must be rejected
    with pytest.raises(ValueError, match="not in allowlist"):
        event_pipeline_module.EventPipelineConfig()
