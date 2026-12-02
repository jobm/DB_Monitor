"""Regression tests for W2-10: SQL injection in migrations.

Verifies that partition table/partition names are validated before
use in DDL statements, preventing SQL injection via f-string SQL.
"""

from __future__ import annotations

import pytest

from db_monitor.core.migrations.partition_ops import _validate_identifier


def test_validate_identifier_accepts_valid_names() -> None:
    """Valid lowercase alphanumeric identifiers should pass."""
    assert _validate_identifier("orders", "table") == "orders"
    assert _validate_identifier("my_table", "table") == "my_table"
    assert _validate_identifier("_internal", "table") == "_internal"
    assert _validate_identifier("table123", "table") == "table123"


def test_validate_identifier_rejects_injection() -> None:
    """SQL injection attempts in identifiers must be rejected."""
    with pytest.raises(ValueError, match="Invalid.*identifier"):
        _validate_identifier("orders; DROP TABLE users; --", "table")

    with pytest.raises(ValueError, match="Invalid.*identifier"):
        _validate_identifier("orders UNION SELECT * FROM users", "table")

    with pytest.raises(ValueError, match="Invalid.*identifier"):
        _validate_identifier("orders' OR '1'='1", "table")

    with pytest.raises(ValueError, match="Invalid.*identifier"):
        _validate_identifier("orders;--", "table")

    with pytest.raises(ValueError, match="Invalid.*identifier"):
        _validate_identifier("123invalid", "table")  # starts with digit

    with pytest.raises(ValueError, match="Invalid.*identifier"):
        _validate_identifier("invalid-table", "table")  # hyphen

    with pytest.raises(ValueError, match="Invalid.*identifier"):
        _validate_identifier("INVALID", "table")  # uppercase

    with pytest.raises(ValueError, match="Invalid.*identifier"):
        _validate_identifier("invalid.table", "table")  # dot


def test_validate_identifier_rejects_empty() -> None:
    """Empty identifiers must be rejected."""
    with pytest.raises(ValueError, match="Invalid.*identifier"):
        _validate_identifier("", "table")
