"""Shared contracts between the control plane and execution adapters."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Protocol


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, default=str)


def hash_value(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def parse_agent_ref(reference: str) -> tuple[str, int]:
    agent_id, separator, raw_revision = reference.rpartition("@")
    if not separator or not agent_id:
        raise ValueError("agent must use the form 'agent-id@revision'")
    try:
        revision = int(raw_revision)
    except ValueError as exc:
        raise ValueError("agent revision must be an integer") from exc
    if revision < 1:
        raise ValueError("agent revision must be positive")
    return agent_id, revision


def derive_effect_key(tenant_id: str, run_id: str, node_id: str, operation: str) -> str:
    """Stable across attempts; deliberately distinct across runs and tenants."""

    return hash_value([tenant_id, run_id, node_id, operation])


class ExecutionGateway(Protocol):
    """Operations invoked by the control plane after its authorization checks."""

    def start_run(self, run_id: str) -> None: ...

    def decide(
        self,
        run_id: str,
        artifact_revision: str,
        decision: str,
        actor: str,
        *,
        request_id: str | None = None,
    ) -> None: ...

    def cancel(self, run_id: str, *, request_id: str | None = None) -> None: ...

    def reconcile(
        self,
        run_id: str,
        effect_key: str,
        resolution: str,
        evidence: str | None = None,
        reason: str | None = None,
        *,
        actor: str | None = None,
        request_id: str | None = None,
    ) -> None: ...

    def recover(self) -> None: ...
