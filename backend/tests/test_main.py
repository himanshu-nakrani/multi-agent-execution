"""Isolated composition-root tests with real routing and a fake gateway.

Each test loads ``app/main.py`` under a unique module name, temporary database
and settings, and a fake execution module. This contains import-time side
effects without subprocess overhead and lets coverage measure the real module.
"""

from __future__ import annotations

import importlib.util
import sys
from dataclasses import replace
from pathlib import Path
from types import ModuleType
from typing import Any, Iterator

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

import app as app_package
import app.config as config
import app.db as db
import app.security as security

BACKEND_ROOT = Path(__file__).resolve().parents[1]
MODULE_NAME = "app._main_contract_under_test"


@pytest.fixture()
def load_main(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Any]:
    engines: list[Any] = []

    def load(*, backend: str = "local") -> Any:
        database_url = f"sqlite:///{tmp_path / 'composition.db'}"
        engine = create_engine(
            database_url, connect_args={"check_same_thread": False}
        )
        engines.append(engine)
        sessions = sessionmaker(
            bind=engine, class_=Session, expire_on_commit=False
        )
        monkeypatch.setattr(db, "engine", engine)
        monkeypatch.setattr(db, "SessionLocal", sessions)
        monkeypatch.setattr(
            config,
            "settings",
            replace(
                config.settings,
                database_url=database_url,
                execution_backend=backend,
                artifact_root=tmp_path / "artifacts",
                demo_auth=True,
            ),
        )
        monkeypatch.setattr(security, "settings", config.settings)

        fake_execution = ModuleType("app.execution")

        class FakeLocalEngine:
            instances: list[Any] = []

            def __init__(self, session_factory: Any) -> None:
                self.session_factory = session_factory
                self.calls: list[str] = []
                self.__class__.instances.append(self)

            def recover(self) -> None:
                self.calls.append("recover")

            def close(self) -> None:
                self.calls.append("close")

        fake_execution.LocalEngine = FakeLocalEngine  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "app.execution", fake_execution)
        monkeypatch.setattr(app_package, "execution", fake_execution, raising=False)

        spec = importlib.util.spec_from_file_location(
            MODULE_NAME, BACKEND_ROOT / "app" / "main.py"
        )
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, MODULE_NAME, module)
        spec.loader.exec_module(module)
        return module

    yield load
    for engine in engines:
        engine.dispose()


def test_composition_root_is_isolated_and_health_uses_selected_backend(
    load_main: Any, tmp_path: Path
) -> None:
    # Arrange/Act
    main = load_main()
    gateway = main.app.state.gateway

    # Assert
    assert main.settings.database_url == f"sqlite:///{tmp_path / 'composition.db'}"
    assert main.settings.artifact_root == tmp_path / "artifacts"
    assert (tmp_path / "composition.db").is_file()
    assert gateway.__class__.__name__ == "FakeLocalEngine"
    assert len(gateway.__class__.instances) == 1
    with TestClient(main.app) as client:
        response = client.get("/health")
        assert response.status_code == 200, response.text
        assert response.json() == {"status": "ok", "execution_backend": "local"}
    assert not (tmp_path / "artifacts").exists()


def test_composition_root_wraps_malformed_requests(load_main: Any) -> None:
    # Arrange
    main = load_main()

    # Act
    with TestClient(main.app) as client:
        malformed = client.post(
            "/v1/agents",
            headers={
                "Authorization": "Bearer demo-author-a",
                "Content-Type": "application/json",
            },
            content=b'{"id":',
        )

    # Assert
    assert malformed.status_code == 422, malformed.text
    detail = malformed.json()["detail"]
    assert detail["code"] == "request_validation_failed"
    assert detail["message"] == "Request validation failed"
    assert isinstance(detail["details"], list)


@pytest.mark.xfail(
    reason=(
        "BUG-012: router-generated 404 responses bypass the FastAPI "
        "HTTPException handler and lack the structured error envelope"
    ),
    strict=True,
)
def test_composition_root_wraps_unknown_route_errors(load_main: Any) -> None:
    # Arrange
    main = load_main()

    # Act
    with TestClient(main.app) as client:
        missing = client.get("/v1/does-not-exist")

    # Assert
    assert missing.status_code == 404, missing.text
    assert missing.json() == {
        "detail": {
            "code": "http_error",
            "message": "Not Found",
            "details": None,
        }
    }


def test_composition_root_cors_allows_console_and_rejects_other_origins(
    load_main: Any,
) -> None:
    # Arrange
    main = load_main()

    # Act/Assert
    with TestClient(main.app) as client:
        allowed = client.options(
            "/v1/runs",
            headers={
                "Origin": "http://localhost:3000",
                "Access-Control-Request-Method": "GET",
                "Access-Control-Request-Headers": "Authorization,Idempotency-Key",
            },
        )
        assert allowed.status_code == 200, allowed.text
        assert allowed.headers["access-control-allow-origin"] == "http://localhost:3000"
        assert "GET" in allowed.headers["access-control-allow-methods"]
        assert "authorization" in allowed.headers["access-control-allow-headers"].lower()
        assert "idempotency-key" in allowed.headers["access-control-allow-headers"].lower()

        health = client.get("/health", headers={"Origin": "http://127.0.0.1:3000"})
        assert health.status_code == 200
        assert health.headers["access-control-allow-origin"] == "http://127.0.0.1:3000"

        denied = client.options(
            "/v1/runs",
            headers={
                "Origin": "https://untrusted.example",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert denied.status_code == 400, denied.text
        assert "access-control-allow-origin" not in denied.headers


def test_lifespan_recovers_and_closes_the_configured_gateway(load_main: Any) -> None:
    # Arrange
    main = load_main()
    gateway = main.app.state.gateway

    # Act/Assert
    with TestClient(main.app) as client:
        assert gateway.calls == ["recover"]
        assert client.get("/health").status_code == 200
        assert gateway.calls == ["recover"]
    assert gateway.calls == ["recover", "close"]


def test_invalid_backend_fails_at_composition_without_artifact_writes(
    load_main: Any, tmp_path: Path
) -> None:
    # Act/Assert
    with pytest.raises(RuntimeError, match="Unknown EXECUTION_BACKEND: invalid"):
        load_main(backend="invalid")
    assert (tmp_path / "composition.db").is_file()
    assert not (tmp_path / "artifacts").exists()
