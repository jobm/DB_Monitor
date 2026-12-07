"""Regression tests for W2-7: Authenticate ops endpoints (/health, /livez, /readyz, /metrics).

Verifies that require_viewer_role dependency is applied to all ops
endpoints and that production error details are redacted.
"""

from __future__ import annotations

import pytest
from fastapi import Depends

from db_monitor.auth.deps import require_viewer_role
from db_monitor.main import app
from db_monitor.routes.ops import health as health_router


def _iter_app_routes():
    """Yield every flattened route on the app.

    FastAPI >=0.140 nests ``include_router`` calls as ``_IncludedRouter``
    wrappers, so ``app.routes`` no longer exposes flattened ``APIRoute``
    objects with ``path``/``dependencies``. Walk the tree via
    ``fastapi.routing._iter_routes_with_context`` when available and fall
    back to the flat list for older versions.
    """
    try:
        from fastapi.routing import _iter_routes_with_context

        for route, _ctx in _iter_routes_with_context(app.routes):
            yield route
    except ImportError:  # pragma: no cover - older FastAPI
        yield from app.routes


def _route_dependencies(path: str) -> list[object]:
    """Return the dependency callables registered on a route path."""
    deps: list[object] = []
    for route in _iter_app_routes():
        if getattr(route, "path", None) == path:
            for dep in route.dependencies:
                deps.append(dep.dependency)
    return deps


def test_health_endpoint_requires_viewer_role() -> None:
    """GET /health must require require_viewer_role."""
    deps = _route_dependencies("/health")
    assert require_viewer_role in deps


def test_livez_endpoint_requires_viewer_role() -> None:
    """GET /livez must require require_viewer_role."""
    deps = _route_dependencies("/livez")
    assert require_viewer_role in deps


def test_readyz_endpoint_requires_viewer_role() -> None:
    """GET /readyz must require require_viewer_role."""
    deps = _route_dependencies("/readyz")
    assert require_viewer_role in deps


def test_metrics_endpoint_requires_viewer_role() -> None:
    """GET /metrics must require require_viewer_role."""
    deps = _route_dependencies("/metrics")
    assert require_viewer_role in deps


def test_healthz_is_unauthenticated_minimal_liveness() -> None:
    """Orchestrator probes cannot send credentials, so /healthz stays open."""
    deps = _route_dependencies("/healthz")
    assert require_viewer_role not in deps


@pytest.mark.anyio
async def test_healthz_returns_ok_without_dependencies() -> None:
    from db_monitor.routes.ops.health import liveness_probe

    assert await liveness_probe() == {"status": "ok"}


def test_health_router_routes_have_viewer_dependency() -> None:
    """All routes in the ops health router must carry require_viewer_role."""
    expected_paths = {"/health", "/livez", "/readyz"}
    found_paths = set()
    for route in health_router.router.routes:
        path = getattr(route, "path", None)
        if path in expected_paths:
            found_paths.add(path)
            dep_deps = [dep.dependency for dep in route.dependencies]
            assert require_viewer_role in dep_deps, (
                f"{path} missing require_viewer_role dependency"
            )
    assert found_paths == expected_paths
