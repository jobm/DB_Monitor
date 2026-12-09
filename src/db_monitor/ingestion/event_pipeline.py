"""Event filtering, validation, and transformation pipeline."""

import importlib
import json
import logging
import os
from collections.abc import Callable
from typing import Any, Optional, cast

from db_monitor.core.models import Event
from db_monitor.ingestion.source_metadata import extract_source_coordinates

logger = logging.getLogger(__name__)

EventProcessor = Callable[[Event], Event | None]


class EventPipelineConfig:
    """Configuration for the event pipeline.

    Loads settings from environment variables for:
    - FILTER_ALLOWED_EVENT_TYPES (comma-separated, e.g. "insert,update")
    - FILTER_IGNORED_EVENT_TYPES (comma-separated, defaults to "unparsed")
    - FILTER_ALLOWED_TABLES (comma-separated, e.g. "public.orders")
    - FILTER_IGNORED_TABLES (comma-separated)
        - VALIDATION_REQUIRED_FIELDS
            (comma-separated keys that must exist in event_data)
    - TRANSFORM_MASK_FIELDS (comma-separated, fields to mask with ***MASKED***)
    - ALLOWED_CUSTOM_PROCESSORS (comma-separated, fully-qualified import
        paths that are permitted in CUSTOM_EVENT_PROCESSORS; empty means
        no custom processors are allowed)
        - CUSTOM_EVENT_PROCESSORS
            (comma-separated import paths such as
            "my_module:processor,my_package.processors.other_processor";
            each must be listed in ALLOWED_CUSTOM_PROCESSORS)
    """

    def __init__(self):
        self.allowed_event_types = self._parse_list(
            os.getenv("FILTER_ALLOWED_EVENT_TYPES")
        )
        self.ignored_event_types = self._parse_list(
            os.getenv("FILTER_IGNORED_EVENT_TYPES", "unparsed")
        )
        self.allowed_tables = self._parse_list(
            os.getenv("FILTER_ALLOWED_TABLES")
        )
        self.ignored_tables = self._parse_list(
            os.getenv("FILTER_IGNORED_TABLES")
        )

        self.required_fields = self._parse_list(
            os.getenv("VALIDATION_REQUIRED_FIELDS")
        )
        self.mask_fields = self._parse_list(
            os.getenv(
                "TRANSFORM_MASK_FIELDS", "password,secret,token,credit_card"
            )
        )
        self.allowed_processors = self._parse_list(
            os.getenv("ALLOWED_CUSTOM_PROCESSORS")
        )
        self.custom_processors = self._load_custom_processors(
            os.getenv("CUSTOM_EVENT_PROCESSORS")
        )

    def _parse_list(
        self, val: Optional[str], default: Optional[list[str]] = None
    ) -> list[str]:
        if not val:
            return default or []
        return [v.strip() for v in val.split(",") if v.strip()]

    def _load_custom_processors(
        self,
        value: Optional[str],
    ) -> list[EventProcessor]:
        """Load custom event-processor callables from import paths."""
        return [
            self._load_processor_reference(reference)
            for reference in self._parse_list(value)
        ]

    def _load_processor_reference(self, reference: str) -> EventProcessor:
        """Resolve a single processor import path into a callable.

        Only processors listed in ALLOWED_CUSTOM_PROCESSORS may be
        loaded. Arbitrary module imports are rejected.
        """
        module_name, attribute_name = self._split_processor_reference(
            reference
        )

        # Enforce allowlist: only pre-approved processor modules may run.
        # An empty allowlist (unset or explicit empty) rejects all processors.
        if reference not in self.allowed_processors:
            raise ValueError(
                "CUSTOM_EVENT_PROCESSORS entry not in allowlist "
                f"'{reference}'. Add it to ALLOWED_CUSTOM_PROCESSORS "
                "or remove it from CUSTOM_EVENT_PROCESSORS."
            )

        try:
            module = importlib.import_module(module_name)
        except ImportError as exc:
            raise ValueError(
                "Invalid CUSTOM_EVENT_PROCESSORS entry "
                f"'{reference}'. Could not import module '{module_name}'."
            ) from exc

        processor = getattr(module, attribute_name, None)
        if not callable(processor):
            raise ValueError(
                "Invalid CUSTOM_EVENT_PROCESSORS entry "
                f"'{reference}'. Expected a callable processor reference."
            )

        return cast(EventProcessor, processor)

    def _split_processor_reference(self, reference: str) -> tuple[str, str]:
        """Split `module:function` or `module.function` references."""
        if ":" in reference:
            module_name, attribute_name = reference.split(":", 1)
        elif "." in reference:
            module_name, attribute_name = reference.rsplit(".", 1)
        else:
            raise ValueError(
                "Invalid CUSTOM_EVENT_PROCESSORS entry "
                f"'{reference}'. Use 'module:function' or 'module.function'."
            )

        if not module_name or not attribute_name:
            raise ValueError(
                "Invalid CUSTOM_EVENT_PROCESSORS entry "
                f"'{reference}'. Use 'module:function' or 'module.function'."
            )

        return module_name, attribute_name


class EventPipeline:
    """Handles filtering, validation, and transformation of Events."""

    def __init__(self, config: Optional[EventPipelineConfig] = None):
        self.config = config or EventPipelineConfig()

    def should_process(self, event: Event) -> bool:
        """Determines if the event passes filtering and validation rules."""

        # 1. Event Type Filtering
        if event.event_type:
            if (
                self.config.allowed_event_types
                and event.event_type not in self.config.allowed_event_types
            ):
                return False
            if event.event_type in self.config.ignored_event_types:
                return False

        # 2. Table Filtering — skip source-coordinate extraction entirely when
        # neither allowed_tables nor ignored_tables is configured; the result
        # would be unused and traversing the event_data dict is pure overhead.
        _has_table_filters = bool(
            self.config.allowed_tables or self.config.ignored_tables
        )
        if event.event_data and isinstance(event.event_data, dict) and _has_table_filters:
            source_coordinates = extract_source_coordinates(event.event_data)
            if source_coordinates is not None:
                candidate_tables = source_coordinates.table_filter_names()

                if self.config.allowed_tables:
                    if not any(
                        candidate in self.config.allowed_tables
                        for candidate in candidate_tables
                    ):
                        return False

                if any(
                    candidate in self.config.ignored_tables
                    for candidate in candidate_tables
                ):
                    return False

        # 3. Schema-based Validation (Required Fields)
        if self.config.required_fields:
            if not event.event_data or not isinstance(event.event_data, dict):
                logger.warning("Event missing event_data, failing validation.")
                return False

            for field in self.config.required_fields:
                if field not in event.event_data:
                    logger.warning(f"Event missing required field: {field}")
                    return False

        return True

    def transform(self, event: Event) -> Event:
        """Apply transformation rules like data masking.

        Masks PII fields in both ``event_data`` and ``raw_payload``
        before the event is persisted, broadcast, or sent to the DLQ.
        This mutates the event in place.
        """
        event = self._apply_custom_processors(event)

        if self.config.mask_fields and isinstance(
            event.event_data, dict
        ):
            self._mask_dict(event.event_data)

        if self.config.mask_fields and event.raw_payload:
            event.raw_payload = self._mask_raw_payload(event.raw_payload)

        return event

    def _mask_raw_payload(self, raw_payload: str) -> str:
        """Mask PII fields in a raw JSON payload string.

        Parses the payload, applies recursive field masking, and
        re-serializes. If the payload is not valid JSON, returns a
        masked placeholder.
        """
        try:
            data = json.loads(raw_payload)
        except (json.JSONDecodeError, TypeError, ValueError):
            return "***MASKED***"

        if isinstance(data, dict):
            self._mask_dict(data)
            return json.dumps(data, separators=(",", ":"))
        if isinstance(data, list):
            for item in data:
                if isinstance(item, dict):
                    self._mask_dict(item)
            return json.dumps(data, separators=(",", ":"))

        return "***MASKED***"

    def _apply_custom_processors(self, event: Event) -> Event:
        """Run configured custom processors in order."""
        current_event = event
        for processor in self.config.custom_processors:
            processed_event = processor(current_event)
            if processed_event is not None:
                current_event = processed_event
        return current_event

    def _mask_dict(self, data: Any):
        if not isinstance(data, dict):
            return

        for key, value in data.items():
            if key in self.config.mask_fields:
                data[key] = "***MASKED***"
            elif isinstance(value, dict):
                self._mask_dict(value)
            elif isinstance(value, list):
                for item in value:
                    if isinstance(item, dict):
                        self._mask_dict(item)


# Default global pipeline instance
event_pipeline = EventPipeline()
