from __future__ import annotations

from types import SimpleNamespace
from typing import Iterator

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
import pytest

import app.security as security_module
from app.routes import get_control_plane, router
from app.security import Identity, require_role, resolve_identity


DEMO_IDENTITIES = {
    "demo-author-a": ("tenant-a", "author-a", frozenset({"author", "operator"})),
    "demo-operator-a": ("tenant-a", "operator-a", frozenset({"operator"})),
    "demo-reviewer-a": ("tenant-a", "reviewer-a", frozenset({"reviewer"})),
    "demo-author-b": ("tenant-b", "author-b", frozenset({"author", "operator"})),
    "demo-operator-b": ("tenant-b", "operator-b", frozenset({"operator"})),
    "demo-reviewer-b": ("tenant-b", "reviewer-b", frozenset({"reviewer"})),
}


class _IdentityControl:
    def list_agents(self, identity: Identity) -> list[dict[str, object]]:
        return [
            {
                "tenant_id": identity.tenant_id,
                "actor": identity.actor,
                "roles": sorted(identity.roles),
            }
        ]


@pytest.fixture
def client() -> Iterator[TestClient]:
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_control_plane] = lambda: _IdentityControl()
    with TestClient(app) as test_client:
        yield test_client


@pytest.mark.parametrize("token", DEMO_IDENTITIES)
def test_every_demo_bearer_token_resolves_its_server_side_identity(token: str) -> None:
    # Arrange
    tenant_id, actor, roles = DEMO_IDENTITIES[token]

    # Act
    identity = resolve_identity(f"Bearer {token}")

    # Assert
    assert identity == Identity(tenant_id, actor, roles)


@pytest.mark.parametrize(
    "authorization",
    [
        None,
        "",
        "Bearer ",
        "Bearer unknown",
        "Basic demo-author-a",
        "Bearer\tdemo-author-a",
        "Bearer demo-author-a extra",
    ],
)
def test_missing_unknown_and_malformed_auth_are_unauthorized(
    authorization: str | None,
) -> None:
    # Arrange/Act
    with pytest.raises(HTTPException) as caught:
        resolve_identity(authorization)

    # Assert
    assert caught.value.status_code == 401
    assert caught.value.detail["code"] == "unauthorized"


@pytest.mark.parametrize("authorization", [None, "Bearer unknown"])
def test_authentication_failures_use_public_error_envelope(
    client: TestClient, authorization: str | None
) -> None:
    # Arrange
    headers = {} if authorization is None else {"Authorization": authorization}

    # Act
    response = client.get("/v1/agents", headers=headers)

    # Assert
    assert response.status_code == 401
    assert response.json()["detail"]["code"] == "unauthorized"
    assert response.json()["detail"]["message"]


@pytest.mark.xfail(
    strict=True,
    reason="BUG-002: resolve_identity accepts a raw demo token without the Bearer scheme",
)
def test_token_without_bearer_scheme_is_rejected_over_http(client: TestClient) -> None:
    # Arrange/Act
    response = client.get(
        "/v1/agents", headers={"Authorization": "demo-author-a"}
    )

    # Assert
    assert response.status_code == 401
    assert response.json()["detail"]["code"] == "unauthorized"


def test_disabled_demo_auth_returns_auth_not_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    monkeypatch.setattr(
        security_module, "settings", SimpleNamespace(demo_auth=False)
    )

    # Act/Assert
    with pytest.raises(HTTPException) as caught:
        resolve_identity("Bearer demo-author-a")
    assert caught.value.status_code == 503
    assert caught.value.detail["code"] == "auth_not_configured"


@pytest.mark.parametrize("token", DEMO_IDENTITIES)
@pytest.mark.parametrize("role", ["author", "operator", "reviewer"])
def test_role_allow_deny_matrix_for_every_demo_identity(token: str, role: str) -> None:
    # Arrange
    tenant_id, actor, roles = DEMO_IDENTITIES[token]
    identity = Identity(tenant_id, actor, roles)

    # Act/Assert
    if role in roles:
        assert require_role(identity, role) is None
    else:
        with pytest.raises(HTTPException) as caught:
            require_role(identity, role)
        assert caught.value.status_code == 403
        assert caught.value.detail["code"] == "forbidden"


def test_unknown_role_is_denied() -> None:
    # Arrange
    identity = Identity("tenant-a", "author-a", frozenset({"author"}))

    # Act/Assert
    with pytest.raises(HTTPException) as caught:
        require_role(identity, "auditor")
    assert caught.value.status_code == 403
    assert caught.value.detail["code"] == "forbidden"
