"""Regression tests for W2-12: Source DB least privilege role.

Verifies that:
- The cdc_replicator role SQL script exists and contains least-privilege grants
- register-connectors.sh requires explicit CONNECTOR_DATABASE_USER (not postgres default)
- register-connectors.sh requires CONNECTOR_DATABASE_PASSWORD_FILE (no inline password default)
"""

from __future__ import annotations

from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_cdc_replicator_role_sql_exists() -> None:
    """The CDC role SQL script must exist."""
    sql_path = REPO_ROOT / "connectors" / "create_cdc_replicator_role.sql"
    assert sql_path.is_file()


def test_cdc_role_sql_has_replication_privilege() -> None:
    """The role must have REPLICATION privilege."""
    sql_path = REPO_ROOT / "connectors" / "create_cdc_replicator_role.sql"
    content = sql_path.read_text()
    assert "REPLICATION" in content


def test_cdc_role_sql_has_select_grants() -> None:
    """The role must have SELECT grants on tables."""
    sql_path = REPO_ROOT / "connectors" / "create_cdc_replicator_role.sql"
    content = sql_path.read_text()
    assert "GRANT SELECT" in content


def test_cdc_role_sql_no_superuser() -> None:
    """The role must not be created as superuser."""
    sql_path = REPO_ROOT / "connectors" / "create_cdc_replicator_role.sql"
    content = sql_path.read_text()
    assert "SUPERUSER" not in content


def test_register_connectors_requires_explicit_user(monkeypatch: pytest.MonkeyPatch) -> None:
    """register-connectors.sh must fail if CONNECTOR_DATABASE_USER is unset."""
    monkeypatch.delenv("CONNECTOR_DATABASE_USER", raising=False)
    monkeypatch.delenv("CONNECTOR_DATABASE_PASSWORD_FILE", raising=False)

    script = REPO_ROOT / "register-connectors.sh"
    content = script.read_text()

    # Must use :? (required variable expansion) for user
    assert "CONNECTOR_DATABASE_USER:?" in content
    # Must not default user to postgres (no :-postgres fallback)
    user_line = [l for l in content.splitlines() if "CONNECTOR_DATABASE_USER" in l][0]
    assert ":-postgres" not in user_line
    # Must use :? (required) not :- (default)
    assert ":?" in user_line


def test_register_connectors_requires_password_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """register-connectors.sh must require CONNECTOR_DATABASE_PASSWORD_FILE."""
    monkeypatch.delenv("CONNECTOR_DATABASE_PASSWORD_FILE", raising=False)

    script = REPO_ROOT / "register-connectors.sh"
    content = script.read_text()

    # Must use :? for password file
    assert "CONNECTOR_DATABASE_PASSWORD_FILE:?" in content
    # Must not default password to postgres
    assert "CONNECTOR_DATABASE_PASSWORD:-postgres" not in content
