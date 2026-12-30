"""Tenant-scoped control-plane use cases for definitions and runs."""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from fastapi import HTTPException
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .config import settings
from .contracts import ExecutionGateway, derive_effect_key, hash_value
from .errors import api_error
from .models import (
    AgentDefinition,
    Approval,
    CostLedger,
    Effect,
    Event,
    IdempotencyRecord,
    NodeAttempt,
    Run,
    WorkflowDefinition,
)
from .schemas import (
    AgentRegistration,
    DecisionCreation,
    ReconciliationCreation,
    RerunCreation,
    RunCreation,
    WorkflowRegistration,
)
from .security import Identity, require_role
from .validation import GraphValidationError, validate_workflow

TERMINAL_STATES = frozenset({"succeeded", "failed", "cancelled", "expired", "rejected", "abandoned"})


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _iso(value: datetime | None) -> str | None:
    value = _as_utc(value)
    return value.isoformat() if value else None


def _payload(value: Any) -> dict[str, Any]:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    return deepcopy(dict(value))


class ControlPlane:
    """Application service; every public operation resolves tenant from Identity."""

    def __init__(self, session: Session, gateway: ExecutionGateway | None = None) -> None:
        self.session = session
        self.gateway = gateway

    def _gateway(self) -> ExecutionGateway:
        if self.gateway is None:
            raise api_error(503, "execution_not_configured", "An execution gateway is required")
        return self.gateway

    @staticmethod
    def _invoke(call: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            return call(*args, **kwargs)
        except HTTPException:
            raise
        except Exception as exc:
            status_code = getattr(exc, "status_code", None)
            code = getattr(exc, "code", None)
            message = getattr(exc, "message", None)
            if status_code is not None and code and message:
                raise api_error(
                    int(status_code), str(code), str(message), getattr(exc, "details", None)
                ) from exc
            raise

    def _key_and_hash(
        self, payload: dict[str, Any], header_key: str | None
    ) -> tuple[str | None, str]:
        body = deepcopy(payload)
        body_key = body.pop("idempotency_key", None)
        if header_key and body_key and header_key != body_key:
            raise api_error(
                409,
                "idempotency_key_mismatch",
                "Header and body idempotency keys must match",
            )
        key = header_key or body_key
        if key is not None and not 1 <= len(key) <= 128:
            raise api_error(422, "invalid_idempotency_key", "Idempotency keys must contain 1-128 characters")
        return key, hash_value(body)

    def _idempotency_record(
        self, identity: Identity, operation: str, key: str | None, request_hash: str
    ) -> IdempotencyRecord | None:
        if key is None:
            return None
        record = self.session.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.tenant_id == identity.tenant_id,
                IdempotencyRecord.operation == operation,
                IdempotencyRecord.key == key,
            )
        )
        if record is not None and record.request_hash != request_hash:
            raise api_error(
                409,
                "idempotency_conflict",
                "The idempotency key was already used with a different payload",
                {"operation": operation},
            )
        return record

    def _store_idempotency(
        self,
        identity: Identity,
        operation: str,
        key: str | None,
        request_hash: str,
        status: int,
        body: dict[str, Any],
    ) -> None:
        if key is not None:
            self.session.add(
                IdempotencyRecord(
                    tenant_id=identity.tenant_id,
                    operation=operation,
                    key=key,
                    request_hash=request_hash,
                    response_status=status,
                    response_body=deepcopy(body),
                )
            )

    @staticmethod
    def _replay(record: IdempotencyRecord | None) -> tuple[int, dict[str, Any]] | None:
        if record is None:
            return None
        return record.response_status, deepcopy(record.response_body)

    def _run(self, identity: Identity, run_id: str) -> Run:
        run = self.session.scalar(
            select(Run).where(Run.run_id == run_id, Run.tenant_id == identity.tenant_id)
        )
        if run is None:
            raise api_error(404, "run_not_found", "Run not found")
        return run

    def _workflow(
        self, identity: Identity, workflow_id: str, revision: int | None = None
    ) -> WorkflowDefinition:
        statement = select(WorkflowDefinition).where(
            WorkflowDefinition.tenant_id == identity.tenant_id,
            WorkflowDefinition.id == workflow_id,
        )
        if revision is None:
            statement = statement.order_by(WorkflowDefinition.revision.desc()).limit(1)
        else:
            statement = statement.where(WorkflowDefinition.revision == revision)
        workflow = self.session.scalar(statement)
        if workflow is None:
            raise api_error(404, "workflow_not_found", "Workflow definition not found")
        return workflow

    def _agents(self, identity: Identity) -> list[AgentDefinition]:
        return list(
            self.session.scalars(
                select(AgentDefinition).where(AgentDefinition.tenant_id == identity.tenant_id)
            )
        )

    def _validated_graph(self, graph: dict[str, Any], identity: Identity) -> dict[str, Any]:
        try:
            return validate_workflow(graph, self._agents(identity))
        except GraphValidationError as exc:
            raise api_error(422, "invalid_graph", "Workflow graph validation failed", exc.issues) from exc

    @staticmethod
    def _agent_body(agent: AgentDefinition) -> dict[str, Any]:
        return {
            "id": agent.id,
            "revision": agent.revision,
            "input_schema": deepcopy(agent.input_schema),
            "output_schema": deepcopy(agent.output_schema),
            "tool_allowlist": deepcopy(agent.tool_allowlist),
            "resource_limits": deepcopy(agent.resource_limits),
            "model_policy": deepcopy(agent.model_policy),
            "created_by": agent.created_by,
            "created_at": _iso(agent.created_at),
        }

    @staticmethod
    def _workflow_body(workflow: WorkflowDefinition) -> dict[str, Any]:
        return {
            "id": workflow.id,
            "revision": workflow.revision,
            "name": workflow.name,
            "graph": deepcopy(workflow.graph),
            "graph_hash": workflow.graph_hash,
            "created_by": workflow.created_by,
            "created_at": _iso(workflow.created_at),
        }

    def register_agent(
        self,
        identity: Identity,
        registration: AgentRegistration | dict[str, Any],
        idempotency_key: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        require_role(identity, "author")
        payload = _payload(registration)
        key, request_hash = self._key_and_hash(payload, idempotency_key)
        operation = "agent.register"
        replay = self._replay(
            self._idempotency_record(identity, operation, key, request_hash)
        )
        if replay:
            return replay

        agent_id = payload["id"]
        revision = int(payload.get("revision", 1))
        existing = self.session.scalar(
            select(AgentDefinition).where(
                AgentDefinition.tenant_id == identity.tenant_id,
                AgentDefinition.id == agent_id,
                AgentDefinition.revision == revision,
            )
        )
        desired = {
            "input_schema": payload.get("input_schema", {"type": "object", "properties": {}}),
            "output_schema": payload.get("output_schema", {"type": "object", "properties": {}}),
            "tool_allowlist": payload.get("tool_allowlist", payload.get("tools", [])),
            "resource_limits": payload.get(
                "resource_limits",
                {
                    "estimated_cost_usd": 0.01,
                    "max_wall_clock_s": 60,
                    "model": "mock",
                    "tokens_in": 100,
                    "tokens_out": 100,
                },
            ),
            "model_policy": payload.get("model_policy", {}),
        }
        receipt = {"id": agent_id, "revision": revision}
        if existing is not None:
            current = {field: getattr(existing, field) for field in desired}
            if hash_value(current) != hash_value(desired):
                raise api_error(
                    409,
                    "immutable_agent_revision",
                    "A registered agent revision cannot be changed",
                    {"id": agent_id, "revision": revision},
                )
            return 200, receipt

        agent = AgentDefinition(
            tenant_id=identity.tenant_id,
            id=agent_id,
            revision=revision,
            **desired,
            created_by=identity.actor,
        )
        self.session.add(agent)
        self._store_idempotency(identity, operation, key, request_hash, 201, receipt)
        self.session.commit()
        return 201, receipt

    def list_agents(self, identity: Identity) -> list[dict[str, Any]]:
        agents = self.session.scalars(
            select(AgentDefinition)
            .where(AgentDefinition.tenant_id == identity.tenant_id)
            .order_by(AgentDefinition.id, AgentDefinition.revision)
        )
        return [self._agent_body(agent) for agent in agents]

    def get_agent(self, identity: Identity, agent_id: str, revision: int | None = None) -> dict[str, Any]:
        statement = select(AgentDefinition).where(
            AgentDefinition.tenant_id == identity.tenant_id,
            AgentDefinition.id == agent_id,
        )
        if revision is None:
            statement = statement.order_by(AgentDefinition.revision.desc()).limit(1)
        else:
            statement = statement.where(AgentDefinition.revision == revision)
        agent = self.session.scalar(statement)
        if agent is None:
            raise api_error(404, "agent_not_found", "Agent definition not found")
        return self._agent_body(agent)

    def register_workflow(
        self,
        identity: Identity,
        registration: WorkflowRegistration | dict[str, Any],
        idempotency_key: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        require_role(identity, "author")
        payload = _payload(registration)
        key, request_hash = self._key_and_hash(payload, idempotency_key)
        operation = "workflow.register"
        replay = self._replay(
            self._idempotency_record(identity, operation, key, request_hash)
        )
        if replay:
            return replay

        graph = {
            "name": payload["name"],
            "nodes": payload["nodes"],
            "limits": payload.get(
                "limits", {"max_cost_usd": 2.50, "max_wall_clock_s": 90000}
            ),
        }
        normalized = self._validated_graph(graph, identity)
        graph_hash = hash_value(normalized)
        name_match = self.session.scalar(
            select(WorkflowDefinition)
            .where(
                WorkflowDefinition.tenant_id == identity.tenant_id,
                WorkflowDefinition.name == payload["name"],
            )
            .order_by(WorkflowDefinition.revision.desc())
            .limit(1)
        )
        requested_id = payload.get("id")
        if requested_id and name_match and name_match.id != requested_id:
            raise api_error(409, "workflow_name_conflict", "Workflow name belongs to another ID")
        workflow_id = requested_id or (name_match.id if name_match else f"wf_{uuid4().hex[:12]}")
        latest = self.session.scalar(
            select(WorkflowDefinition)
            .where(
                WorkflowDefinition.tenant_id == identity.tenant_id,
                WorkflowDefinition.id == workflow_id,
            )
            .order_by(WorkflowDefinition.revision.desc())
            .limit(1)
        )
        if latest is not None and latest.graph_hash == graph_hash:
            return 200, {
                "id": latest.id,
                "revision": latest.revision,
                "graph_hash": latest.graph_hash,
            }
        revision = (latest.revision + 1) if latest else 1
        workflow = WorkflowDefinition(
            tenant_id=identity.tenant_id,
            id=workflow_id,
            revision=revision,
            name=payload["name"],
            graph=normalized,
            graph_hash=graph_hash,
            created_by=identity.actor,
        )
        receipt = {"id": workflow_id, "revision": revision, "graph_hash": graph_hash}
        self.session.add(workflow)
        self._store_idempotency(identity, operation, key, request_hash, 201, receipt)
        self.session.commit()
        return 201, receipt

    def list_workflows(self, identity: Identity) -> list[dict[str, Any]]:
        workflows = self.session.scalars(
            select(WorkflowDefinition)
            .where(WorkflowDefinition.tenant_id == identity.tenant_id)
            .order_by(WorkflowDefinition.id, WorkflowDefinition.revision)
        )
        return [self._workflow_body(workflow) for workflow in workflows]

    def get_workflow(
        self, identity: Identity, workflow_id: str, revision: int | None = None
    ) -> dict[str, Any]:
        return self._workflow_body(self._workflow(identity, workflow_id, revision))

    def create_run(
        self,
        identity: Identity,
        creation: RunCreation | dict[str, Any],
        idempotency_key: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        require_role(identity, "operator")
        payload = _payload(creation)
        return self._launch(
            identity,
            workflow_id=payload["workflow_id"],
            revision=int(payload["revision"]),
            inputs=payload.get("inputs", {}),
            parent_run_id=payload.get("parent_run_id"),
            request_payload=payload,
            header_key=idempotency_key,
            operation="run.create",
        )

    @staticmethod
    def _accepted_run_body(run: Run) -> dict[str, Any]:
        body = {
            "run_id": run.run_id,
            "status": "queued",
            "pinned": deepcopy(run.pinned),
        }
        if run.parent_run_id:
            body["parent_run_id"] = run.parent_run_id
        return body

    def _existing_run_replay(
        self, identity: Identity, operation: str, key: str | None, request_hash: str
    ) -> tuple[int, dict[str, Any]] | None:
        if key is None:
            return None
        run = self.session.scalar(
            select(Run).where(
                Run.tenant_id == identity.tenant_id,
                Run.idempotency_key == key,
            )
        )
        if run is None:
            return None
        if run.request_hash != request_hash:
            raise api_error(
                409,
                "idempotency_conflict",
                "The idempotency key was already used with a different payload",
                {"operation": operation},
            )
        return 202, self._accepted_run_body(run)

    def _launch(
        self,
        identity: Identity,
        *,
        workflow_id: str,
        revision: int,
        inputs: dict[str, Any],
        parent_run_id: str | None,
        request_payload: dict[str, Any],
        header_key: str | None,
        operation: str,
    ) -> tuple[int, dict[str, Any]]:
        key, payload_hash = self._key_and_hash(request_payload, header_key)
        # Include the operation so equal rerun inputs for different parents can
        # never replay each other's run through the tenant-wide key constraint.
        request_hash = hash_value([operation, payload_hash])
        replay = self._replay(
            self._idempotency_record(identity, operation, key, request_hash)
        )
        if replay:
            return replay
        existing = self._existing_run_replay(identity, operation, key, request_hash)
        if existing:
            return existing
        gateway = self._gateway()
        workflow = self._workflow(identity, workflow_id, revision)
        if parent_run_id is not None:
            self._run(identity, parent_run_id)
        graph = self._validated_graph(workflow.graph, identity)
        limits = graph["limits"]
        max_cost = float(limits["max_cost_usd"])
        max_wall_clock = int(limits["max_wall_clock_s"])

        estimated_cost = 0.0
        for node in graph["nodes"]:
            resolved = node.get("resolved_agent")
            if not resolved:
                continue
            resource_limits = resolved.get("resource_limits") or {}
            estimated_cost += float(resource_limits.get("estimated_cost_usd", 0.01))
            if int(resource_limits.get("max_wall_clock_s", 60)) > max_wall_clock:
                raise api_error(
                    422,
                    "budget_exceeded",
                    "A node exceeds the workflow wall-clock budget",
                    {"node": node["id"], "field": "resource_limits.max_wall_clock_s"},
                )
        if estimated_cost > max_cost:
            raise api_error(
                422,
                "budget_exceeded",
                "Estimated node cost exceeds the workflow budget",
                {"estimated_cost_usd": estimated_cost, "max_cost_usd": max_cost},
            )
        reserved = self.session.scalar(
            select(func.coalesce(func.sum(Run.cost_reserved), 0.0)).where(
                Run.tenant_id == identity.tenant_id,
                Run.status.not_in(TERMINAL_STATES),
            )
        ) or 0.0
        if float(reserved) + max_cost > settings.tenant_budget_usd:
            raise api_error(
                422,
                "budget_exceeded",
                "The tenant's remaining run budget is insufficient",
                {"reserved_usd": float(reserved), "requested_usd": max_cost},
            )

        now = _utcnow()
        run_id = f"run_{uuid4().hex}"
        pinned_agents = {
            node["agent"]: deepcopy(node["resolved_agent"])
            for node in graph["nodes"]
            if node.get("type", "activity") == "activity"
        }
        pinned = {
            "agents": pinned_agents,
            "policies": {"approval_ttl_seconds": int(settings.approval_ttl_seconds)},
        }
        run = Run(
            run_id=run_id,
            engine_id=run_id,
            tenant_id=identity.tenant_id,
            workflow_id=workflow_id,
            workflow_revision=revision,
            status="queued",
            inputs=deepcopy(inputs),
            pinned=pinned,
            graph=graph,
            idempotency_key=key,
            request_hash=request_hash,
            parent_run_id=parent_run_id,
            started_by=identity.actor,
            cost_reserved=max_cost,
            cost_spent=0.0,
            started_at=now,
        )
        try:
            self.session.add(run)
            for node in graph["nodes"]:
                # Reservations are appended by the execution adapter at dispatch.
                # Ordinal zero is not an attempt and must not be counted twice.
                effect = node.get("effect")
                if effect:
                    effect_key = derive_effect_key(
                        identity.tenant_id, run_id, node["id"], effect["operation"]
                    )
                    self.session.add(
                        Effect(
                            tenant_id=identity.tenant_id,
                            effect_key=effect_key,
                            run_id=run_id,
                            node_id=node["id"],
                            destination=effect["destination"],
                            operation=effect["operation"],
                            status="intended",
                        )
                    )
            self._record_event(
                run,
                "run.created",
                {
                    "workflow_id": workflow_id,
                    "workflow_revision": revision,
                    "parent_run_id": parent_run_id,
                    "graph_hash": hash_value(graph),
                },
            )
            self.session.commit()
        except IntegrityError:
            self.session.rollback()
            # The unique tenant/key constraint elects one winner. Its run is
            # visible after the loser's constraint wait; replay that run.
            existing = self._existing_run_replay(identity, operation, key, request_hash)
            if existing:
                return existing
            raise
        self._invoke(gateway.start_run, run_id)
        body = self._accepted_run_body(run)
        self._store_idempotency(identity, operation, key, request_hash, 202, body)
        self.session.commit()
        return 202, body

    def _record_event(self, run: Run, event_type: str, payload: dict[str, Any]) -> Event:
        largest_seq = self.session.scalar(
            select(func.max(Event.seq)).where(
                Event.tenant_id == run.tenant_id, Event.run_id == run.run_id
            )
        ) or 0
        seq = max(int(largest_seq), int(run.last_event_seq or 0)) + 1
        event = Event(
            event_id=f"evt_{uuid4().hex}",
            run_id=run.run_id,
            tenant_id=run.tenant_id,
            seq=seq,
            schema_version=1,
            type=event_type,
            trace_id=uuid4().hex,
            payload=deepcopy(payload),
        )
        self.session.add(event)
        projected_seq = self.session.scalar(
            select(Run.projection_seq).where(
                Run.tenant_id == run.tenant_id, Run.run_id == run.run_id
            )
        )
        if projected_seq is None:
            projected_seq = int(run.projection_seq or 0)
        run.last_event_seq = seq
        # Advancing over a gap would hide engine projection lag. Only advance
        # when this event is the next contiguous projected sequence.
        run.projection_seq = seq if int(projected_seq) >= seq - 1 else int(projected_seq)
        return event

    def list_runs(self, identity: Identity, status: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        statement = select(Run).where(Run.tenant_id == identity.tenant_id)
        if status:
            statement = statement.where(Run.status == status)
        runs = self.session.scalars(statement.order_by(Run.created_at.desc()).limit(limit))
        return [
            {
                "run_id": run.run_id,
                "status": run.status,
                "workflow_id": run.workflow_id,
                "workflow_revision": run.workflow_revision,
                "parent_run_id": run.parent_run_id,
                "created_at": _iso(run.created_at),
                "updated_at": _iso(run.updated_at),
            }
            for run in runs
        ]

    @staticmethod
    def _effect_body(effect: Effect) -> dict[str, Any]:
        return {
            "effect_key": effect.effect_key,
            "run_id": effect.run_id,
            "node_id": effect.node_id,
            "destination": effect.destination,
            "operation": effect.operation,
            "status": effect.status,
            "receipt_ref": effect.receipt_ref,
            "evidence": effect.evidence,
            "created_at": _iso(effect.created_at),
            "updated_at": _iso(effect.updated_at),
        }

    @staticmethod
    def _approval_body(approval: Approval) -> dict[str, Any]:
        return {
            "artifact_revision": approval.artifact_revision,
            "actor": approval.actor,
            "role": approval.role,
            "decision": approval.decision,
            "accepted": approval.accepted,
            "reason": approval.reason,
            "decided_at": _iso(approval.decided_at),
            "expires_at": _iso(approval.expires_at),
        }

    def _effects(self, identity: Identity, run_id: str) -> list[Effect]:
        return list(
            self.session.scalars(
                select(Effect)
                .where(Effect.tenant_id == identity.tenant_id, Effect.run_id == run_id)
                .order_by(Effect.id)
            )
        )

    def _compensation(self, run: Run, effects: list[Effect]) -> list[dict[str, Any]]:
        if not run.cancel_requested and run.status != "cancelled":
            return []
        return [
            {
                "effect_key": effect.effect_key,
                "node_id": effect.node_id,
                "destination": effect.destination,
                "operation": effect.operation,
                "receipt_ref": effect.receipt_ref,
                "reason": "explicit_compensation_required",
            }
            for effect in effects
            if effect.status in {"confirmed", "reconciled"}
        ]

    def inspect_run(self, identity: Identity, run_id: str) -> dict[str, Any]:
        run = self._run(identity, run_id)
        attempts = list(
            self.session.scalars(
                select(NodeAttempt)
                .where(NodeAttempt.tenant_id == identity.tenant_id, NodeAttempt.run_id == run_id)
                .order_by(NodeAttempt.node_id, NodeAttempt.ordinal)
            )
        )
        by_node: dict[str, list[NodeAttempt]] = {}
        for attempt in attempts:
            by_node.setdefault(attempt.node_id, []).append(attempt)
        completed = {
            node_id
            for node_id, node_attempts in by_node.items()
            if node_attempts[-1].status == "succeeded"
        }
        nodes: list[dict[str, Any]] = []
        for node in run.graph.get("nodes", []):
            node_attempts = by_node.get(node["id"], [])
            latest = node_attempts[-1] if node_attempts else None
            state = latest.status if latest else "pending"
            required = set(node.get("depends_on", []))
            if (
                not latest
                and run.status == "waiting_for_approval"
                and node.get("type") == "approval"
                and required.issubset(completed)
            ):
                state = "waiting_for_approval"
            nodes.append(
                {
                    "id": node["id"],
                    "state": state,
                    "attempts": len(node_attempts),
                    "output_ref": latest.output_ref if latest else None,
                    "output_hash": latest.output_hash if latest else None,
                    "error_class": latest.error_class if latest else None,
                    "input_manifest": deepcopy(latest.input_manifest if latest else {}),
                    "attempt_history": [
                        {
                            "ordinal": attempt.ordinal,
                            "lease_id": attempt.lease_id,
                            "status": attempt.status,
                            "input_ref": attempt.input_ref,
                            "output_ref": attempt.output_ref,
                            "output_hash": attempt.output_hash,
                            "input_manifest": deepcopy(attempt.input_manifest or {}),
                            "error_class": attempt.error_class,
                            "started_at": _iso(attempt.started_at),
                            "finished_at": _iso(attempt.finished_at),
                        }
                        for attempt in node_attempts
                    ],
                }
            )
        effects = self._effects(identity, run_id)
        approvals = list(
            self.session.scalars(
                select(Approval)
                .where(Approval.tenant_id == identity.tenant_id, Approval.run_id == run_id)
                .order_by(Approval.id)
            )
        )
        ledger = list(
            self.session.scalars(
                select(CostLedger)
                .where(CostLedger.tenant_id == identity.tenant_id, CostLedger.run_id == run_id)
                .order_by(CostLedger.id)
            )
        )
        largest_seq = self.session.scalar(
            select(func.max(Event.seq)).where(
                Event.tenant_id == identity.tenant_id, Event.run_id == run_id
            )
        ) or 0
        last_seq = max(int(run.last_event_seq or 0), int(largest_seq))
        projected_seq = int(run.projection_seq or 0)
        lag_ms = 0
        if projected_seq < last_seq:
            first_unprojected = self.session.scalar(
                select(Event)
                .where(
                    Event.tenant_id == identity.tenant_id,
                    Event.run_id == run_id,
                    Event.seq > projected_seq,
                )
                .order_by(Event.seq)
                .limit(1)
            )
            timestamp = _as_utc(first_unprojected.created_at) if first_unprojected else _as_utc(run.updated_at)
            if timestamp:
                lag_ms = max(0, int((_utcnow() - timestamp).total_seconds() * 1000))
        return {
            "run_id": run.run_id,
            "status": run.status,
            "workflow_id": run.workflow_id,
            "workflow_revision": run.workflow_revision,
            "artifact_revision": run.artifact_revision,
            "approval_expires_at": _iso(run.approval_expires_at),
            "parent_run_id": run.parent_run_id,
            "inputs": deepcopy(run.inputs),
            "completed_nodes": [node["id"] for node in run.graph.get("nodes", []) if node["id"] in completed],
            "nodes": nodes,
            "cost": {"reserved_usd": run.cost_reserved, "spent_usd": run.cost_spent},
            "cost_ledger": [
                {
                    "node_id": entry.node_id,
                    "attempt_ordinal": entry.attempt_ordinal,
                    "reserved_usd": entry.reserved_usd,
                    "actual_usd": entry.actual_usd,
                    "model": entry.model,
                    "tokens_in": entry.tokens_in,
                    "tokens_out": entry.tokens_out,
                }
                for entry in ledger
            ],
            "projection": {
                "last_event_seq": last_seq,
                "projected_event_seq": projected_seq,
                "lag_ms": lag_ms,
            },
            "effects": [self._effect_body(effect) for effect in effects],
            "approvals": [self._approval_body(approval) for approval in approvals],
            "compensation_required": self._compensation(run, effects),
        }

    def list_events(
        self, identity: Identity, run_id: str, after_seq: int = 0, limit: int = 500
    ) -> list[dict[str, Any]]:
        self._run(identity, run_id)
        events = self.session.scalars(
            select(Event)
            .where(
                Event.tenant_id == identity.tenant_id,
                Event.run_id == run_id,
                Event.seq > after_seq,
            )
            .order_by(Event.seq)
            .limit(limit)
        )
        return [
            {
                "event_id": event.event_id,
                "seq": event.seq,
                "schema_version": event.schema_version,
                "type": event.type,
                "trace_id": event.trace_id,
                "payload": deepcopy(event.payload),
                "created_at": _iso(event.created_at),
            }
            for event in events
        ]

    def _reject_decision(
        self,
        run: Run,
        identity: Identity,
        payload: dict[str, Any],
        status_code: int,
        code: str,
        message: str,
    ) -> None:
        role = next((role for role in ("reviewer", "operator", "author") if role in identity.roles), "none")
        expires_at = _as_utc(run.approval_expires_at) or _utcnow()
        self.session.add(
            Approval(
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                artifact_revision=payload["artifact_revision"],
                actor=identity.actor,
                role=role,
                decision=payload["decision"],
                accepted=False,
                reason=code,
                expires_at=expires_at,
            )
        )
        self._record_event(
            run,
            "approval.rejected",
            {
                "actor": identity.actor,
                "artifact_revision": payload["artifact_revision"],
                "decision": payload["decision"],
                "reason": code,
            },
        )
        self.session.commit()
        raise api_error(status_code, code, message, {"run_id": run.run_id})

    def decide(
        self,
        identity: Identity,
        run_id: str,
        creation: DecisionCreation | dict[str, Any],
        idempotency_key: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        run = self._run(identity, run_id)
        payload = _payload(creation)
        key, request_hash = self._key_and_hash(payload, idempotency_key)
        operation = f"run.decision:{run_id}"
        replay = self._replay(
            self._idempotency_record(identity, operation, key, request_hash)
        )
        if replay:
            return replay
        if "reviewer" not in identity.roles:
            self._reject_decision(run, identity, payload, 403, "forbidden", "The reviewer role is required")
        if identity.actor == run.started_by:
            self._reject_decision(run, identity, payload, 403, "self_approval_denied", "The run starter cannot approve it")
        if run.status != "waiting_for_approval":
            self._reject_decision(run, identity, payload, 409, "invalid_run_state", "The run is not waiting for approval")
        now = _utcnow()
        expires_at = _as_utc(run.approval_expires_at)
        if expires_at is None or now >= expires_at:
            run.status = "expired"
            run.finished_at = now
            self._reject_decision(run, identity, payload, 409, "approval_expired", "The approval wait has expired")
        if payload["artifact_revision"] != run.artifact_revision:
            self._reject_decision(run, identity, payload, 409, "stale_artifact_revision", "The artifact revision is not current")

        gateway = self._gateway()
        try:
            self._invoke(
                gateway.decide,
                run_id,
                payload["artifact_revision"],
                payload["decision"],
                identity.actor,
            )
        except HTTPException as exc:
            if isinstance(exc.detail, dict):
                self._reject_decision(
                    run,
                    identity,
                    payload,
                    int(exc.status_code),
                    str(exc.detail.get("code", "decision_rejected")),
                    str(exc.detail.get("message", "The execution engine rejected the decision")),
                )
            raise
        # The workflow/engine owns the accepted transition and its audit event.
        # Refresh the projection instead of writing a second transition here.
        self.session.expire_all()
        run = self._run(identity, run_id)
        body = {
            "run_id": run_id,
            "status": run.status,
            "artifact_revision": payload["artifact_revision"],
            "decision": payload["decision"],
            "accepted": True,
        }
        self._store_idempotency(identity, operation, key, request_hash, 202, body)
        self.session.commit()
        return 202, body

    def _cancellation_body(self, identity: Identity, run: Run) -> dict[str, Any]:
        effects = self._effects(identity, run.run_id)
        compensation = self._compensation(run, effects)
        return {
            "run_id": run.run_id,
            "status": run.status,
            "cancel_requested": run.cancel_requested,
            "completed_effects": [
                self._effect_body(effect)
                for effect in effects
                if effect.status in {"confirmed", "reconciled"}
            ],
            "compensation_required": compensation,
        }

    def cancel(
        self, identity: Identity, run_id: str, idempotency_key: str | None = None
    ) -> tuple[int, dict[str, Any]]:
        run = self._run(identity, run_id)
        require_role(identity, "operator")
        payload: dict[str, Any] = {}
        key, request_hash = self._key_and_hash(payload, idempotency_key)
        operation = f"run.cancel:{run_id}"
        replay = self._replay(
            self._idempotency_record(identity, operation, key, request_hash)
        )
        if replay:
            if run.cancel_requested or run.status in TERMINAL_STATES:
                # Cancel has an endpoint-specific contract: repeats return 200
                # with current terminal state, even when the key is reused.
                return 200, self._cancellation_body(identity, run)
            return replay
        if run.cancel_requested or run.status in TERMINAL_STATES:
            return 200, self._cancellation_body(identity, run)
        gateway = self._gateway()
        self._invoke(gateway.cancel, run_id)
        self.session.expire_all()
        run = self._run(identity, run_id)
        body = self._cancellation_body(identity, run)
        self._store_idempotency(identity, operation, key, request_hash, 202, body)
        self.session.commit()
        return 202, body

    def reconcile(
        self,
        identity: Identity,
        run_id: str,
        creation: ReconciliationCreation | dict[str, Any],
        idempotency_key: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        run = self._run(identity, run_id)
        require_role(identity, "operator")
        payload = _payload(creation)
        key, request_hash = self._key_and_hash(payload, idempotency_key)
        operation = f"run.reconcile:{run_id}"
        replay = self._replay(
            self._idempotency_record(identity, operation, key, request_hash)
        )
        if replay:
            return replay
        effect = self.session.scalar(
            select(Effect).where(
                Effect.tenant_id == identity.tenant_id,
                Effect.run_id == run_id,
                Effect.effect_key == payload["effect_key"],
            )
        )
        if effect is None:
            raise api_error(404, "effect_not_found", "Effect not found for this run")
        resolution = payload["resolution"]
        if resolution == "confirmed" and not payload.get("evidence"):
            raise api_error(422, "invalid_reconciliation", "Confirmed effects require evidence")
        if resolution == "abandoned" and not payload.get("reason"):
            raise api_error(422, "invalid_reconciliation", "Abandoned effects require a reason")
        current_resolution = (
            "abandoned" if effect.status == "abandoned"
            else "confirmed" if effect.status in {"confirmed", "reconciled"}
            else None
        )
        if current_resolution:
            if current_resolution != resolution:
                raise api_error(409, "effect_already_resolved", "The effect has a different resolution")
            return 200, {
                "run_id": run_id,
                "status": run.status,
                "effect": self._effect_body(effect),
                "resolution": resolution,
            }
        if effect.status != "uncertain":
            raise api_error(409, "invalid_effect_state", "Only uncertain effects require reconciliation")
        gateway = self._gateway()
        self._invoke(
            gateway.reconcile,
            run_id,
            effect.effect_key,
            resolution,
            payload.get("evidence"),
            payload.get("reason"),
        )
        self.session.expire_all()
        run = self._run(identity, run_id)
        effect = self.session.scalar(
            select(Effect).where(
                Effect.tenant_id == identity.tenant_id,
                Effect.run_id == run_id,
                Effect.effect_key == payload["effect_key"],
            )
        )
        body = {
            "run_id": run_id,
            "status": run.status,
            "effect": self._effect_body(effect),
            "resolution": resolution,
        }
        self._store_idempotency(identity, operation, key, request_hash, 202, body)
        self.session.commit()
        return 202, body

    def rerun(
        self,
        identity: Identity,
        run_id: str,
        creation: RerunCreation | dict[str, Any],
        idempotency_key: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        require_role(identity, "operator")
        original = self._run(identity, run_id)
        if original.status not in TERMINAL_STATES:
            raise api_error(409, "invalid_run_state", "Only a finished run can be rerun")
        payload = _payload(creation)
        return self._launch(
            identity,
            workflow_id=original.workflow_id,
            revision=original.workflow_revision,
            inputs=payload.get("inputs", {}),
            parent_run_id=original.run_id,
            request_payload=payload,
            header_key=idempotency_key,
            operation=f"run.rerun:{run_id}",
        )
