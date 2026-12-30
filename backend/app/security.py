"""Server-side identity resolution for the demo deployment.

Demo bearer tokens map to fixed server-side identities.  Client JSON never
selects a tenant or role.  Replace this module with the deployment's JWT
verifier without changing the service interfaces.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Header

from .config import settings
from .errors import api_error


@dataclass(frozen=True)
class Identity:
    tenant_id: str
    actor: str
    roles: frozenset[str]


_DEMO_IDENTITIES = {
    "demo-author-a": Identity("tenant-a", "author-a", frozenset({"author", "operator"})),
    "demo-operator-a": Identity("tenant-a", "operator-a", frozenset({"operator"})),
    "demo-reviewer-a": Identity("tenant-a", "reviewer-a", frozenset({"reviewer"})),
    "demo-author-b": Identity("tenant-b", "author-b", frozenset({"author", "operator"})),
    "demo-operator-b": Identity("tenant-b", "operator-b", frozenset({"operator"})),
    "demo-reviewer-b": Identity("tenant-b", "reviewer-b", frozenset({"reviewer"})),
}


def resolve_identity(authorization: Annotated[str | None, Header()] = None) -> Identity:
    if not settings.demo_auth:
        raise api_error(503, "auth_not_configured", "Deploy an authentication verifier")
    token = authorization.removeprefix("Bearer ").strip() if authorization else ""
    identity = _DEMO_IDENTITIES.get(token)
    if identity is None:
        raise api_error(401, "unauthorized", "A valid demo bearer token is required")
    return identity


def require_role(identity: Identity, role: str) -> None:
    if role not in identity.roles:
        raise api_error(403, "forbidden", f"The {role} role is required")


CurrentIdentity = Annotated[Identity, Depends(resolve_identity)]
