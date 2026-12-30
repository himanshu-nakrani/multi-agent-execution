from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.control import ControlPlane
from app.db import Base, get_db
from app.execution import ExecutionError
from app.models import Approval, Effect, Event, NodeAttempt, Run
from app.routes import router
from app.schemas import DecisionCreation
from app.security import Identity

AUTHOR_A = {"Authorization": "Bearer demo-author-a"}
OPERATOR_A = {"Authorization": "Bearer demo-operator-a"}
REVIEWER_A = {"Authorization": "Bearer demo-reviewer-a"}
AUTHOR_B = {"Authorization": "Bearer demo-author-b"}
REVIEWER_B = {"Authorization": "Bearer demo-reviewer-b"}
OBJECT_SCHEMA = {"type": "object", "properties": {}}


class FakeGateway:
    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self.session_factory = session_factory
        self.start_calls: list[str] = []
        self.decide_calls: list[tuple[str, str, str, str]] = []
        self.cancel_calls: list[str] = []
        self.reconcile_calls: list[tuple[Any, ...]] = []
        self.decision_request_ids: list[str | None] = []
        self.cancel_request_ids: list[str | None] = []
        self.reconcile_request_ids: list[str | None] = []
        self.reconcile_actors: list[str | None] = []

    def start_run(self, run_id: str) -> None:
        self.start_calls.append(run_id)
        with self.session_factory() as session:
            run = session.get(Run, run_id)
            if run is not None and run.status == "queued":
                run.status = "running"
                session.commit()

    @staticmethod
    def _record(session: Session, run: Run, event_type: str) -> None:
        run.last_event_seq = (run.last_event_seq or 0) + 1
        session.add(
            Event(
                event_id=f"evt-fake-{run.run_id}-{run.last_event_seq}",
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                seq=run.last_event_seq,
                schema_version=1,
                type=event_type,
                trace_id="trace-fake",
                payload={"run_status": run.status},
            )
        )

    def decide(
        self,
        run_id: str,
        artifact_revision: str,
        decision: str,
        actor: str,
        *,
        request_id: str | None = None,
    ) -> None:
        self.decide_calls.append((run_id, artifact_revision, decision, actor))
        self.decision_request_ids.append(request_id)
        expired = False
        with self.session_factory() as session:
            run = session.get(Run, run_id)
            expires_at = run.approval_expires_at
            if expires_at is not None and expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            expired = run.status == "expired" or (
                expires_at is not None and expires_at <= datetime.now(timezone.utc)
            )
            if expired:
                now = datetime.now(timezone.utc)
                for attempt in session.scalars(
                    select(NodeAttempt).where(
                        NodeAttempt.run_id == run_id, NodeAttempt.status == "waiting"
                    )
                ):
                    attempt.status = "expired"
                    attempt.error_class = "approval_expired"
                    attempt.finished_at = now
                run.status = "expired"
                run.finished_at = now
                self._record(session, run, "approval.expired")
                session.commit()
            else:
                run.status = "running" if decision == "approve" else "rejected"
                run.approval_expires_at = None
                session.add(
                    Approval(
                        run_id=run_id,
                        tenant_id=run.tenant_id,
                        artifact_revision=artifact_revision,
                        actor=actor,
                        role="reviewer",
                        decision=decision,
                        accepted=True,
                        expires_at=expires_at,
                    )
                )
                self._record(session, run, "approval.decided")
                session.commit()
        if expired:
            raise ExecutionError(409, "approval_expired", "The approval wait has expired")

    def cancel(self, run_id: str, *, request_id: str | None = None) -> None:
        self.cancel_calls.append(run_id)
        self.cancel_request_ids.append(request_id)
        with self.session_factory() as session:
            run = session.get(Run, run_id)
            run.cancel_requested = True
            run.status = "cancelled"
            run.finished_at = datetime.now(timezone.utc)
            self._record(session, run, "run.cancelled")
            session.commit()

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
    ) -> None:
        self.reconcile_calls.append((run_id, effect_key, resolution, evidence, reason))
        self.reconcile_actors.append(actor)
        self.reconcile_request_ids.append(request_id)
        with self.session_factory() as session:
            run = session.get(Run, run_id)
            effect = session.scalar(select(Effect).where(Effect.effect_key == effect_key))
            effect.status = "reconciled" if resolution == "confirmed" else "abandoned"
            effect.evidence = evidence if resolution == "confirmed" else reason
            run.status = "running" if resolution == "confirmed" else "abandoned"
            self._record(session, run, "effect.reconciled")
            session.commit()

    def recover(self) -> None:
        pass


@pytest.fixture()
def env() -> Any:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, class_=Session, expire_on_commit=False)
    gateway = FakeGateway(session_factory)
    app = FastAPI()
    app.state.gateway = gateway
    app.include_router(router)

    def override_db() -> Any:
        with session_factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_db
    with TestClient(app) as client:
        yield SimpleNamespace(
            client=client, sessions=session_factory, gateway=gateway, engine=engine
        )
    Base.metadata.drop_all(engine)
    engine.dispose()


def register_agent(
    env: Any,
    agent_id: str = "agent",
    revision: int = 1,
    *,
    input_schema: dict[str, Any] | None = None,
    output_schema: dict[str, Any] | None = None,
    tools: list[str] | None = None,
    estimated_cost: float = 0.01,
    max_wall_clock: int = 60,
    headers: dict[str, str] = AUTHOR_A,
) -> Any:
    return env.client.post(
        "/v1/agents",
        headers=headers,
        json={
            "id": agent_id,
            "revision": revision,
            "input_schema": input_schema or OBJECT_SCHEMA,
            "output_schema": output_schema or OBJECT_SCHEMA,
            "tool_allowlist": tools or [],
            "resource_limits": {
                "estimated_cost_usd": estimated_cost,
                "max_wall_clock_s": max_wall_clock,
                "model": "mock",
                "tokens_in": 10,
                "tokens_out": 20,
            },
        },
    )


def register_workflow(
    env: Any,
    nodes: list[dict[str, Any]],
    *,
    name: str = "workflow",
    workflow_id: str | None = None,
    limits: dict[str, Any] | None = None,
    headers: dict[str, str] = AUTHOR_A,
) -> Any:
    payload: dict[str, Any] = {
        "name": name,
        "nodes": nodes,
        "limits": limits or {"max_cost_usd": 2.5, "max_wall_clock_s": 90000},
    }
    if workflow_id is not None:
        payload["id"] = workflow_id
    return env.client.post("/v1/workflows", headers=headers, json=payload)


def activity(
    node_id: str = "work",
    *,
    agent: str = "agent@1",
    depends_on: list[str] | None = None,
    **extra: Any,
) -> dict[str, Any]:
    return {
        "id": node_id,
        "agent": agent,
        "depends_on": depends_on or [],
        **extra,
    }


def create_run(env: Any, workflow_id: str, revision: int = 1, **extra: Any) -> Any:
    return env.client.post(
        "/v1/runs",
        headers=AUTHOR_A,
        json={"workflow_id": workflow_id, "revision": revision, **extra},
    )


def test_valid_registration_launch_and_immutable_revisions(env: Any) -> None:
    assert register_agent(env, tools=["mcp:search"]).status_code == 201
    nodes = [
        activity("research", tools=["mcp:search"]),
        {"id": "review", "type": "approval", "depends_on": ["research"]},
        activity(
            "publish",
            depends_on=["review"],
            effect={"destination": "mock-outbox", "operation": "publish"},
        ),
    ]
    registered = register_workflow(env, nodes)
    assert registered.status_code == 201, registered.text
    workflow = registered.json()
    assert workflow["revision"] == 1
    assert len(workflow["graph_hash"]) == 64

    launched = create_run(env, workflow["id"], inputs={"topic": "durable"})
    assert launched.status_code == 202, launched.text
    body = launched.json()
    assert body["status"] == "queued"
    assert body["pinned"]["agents"]["agent@1"]["revision"] == 1
    assert body["pinned"]["policies"]["approval_ttl_seconds"] == 86400
    assert env.gateway.start_calls == [body["run_id"]]

    with env.sessions() as session:
        run = session.get(Run, body["run_id"])
        assert run.graph["nodes"][0]["resolved_agent"]["id"] == "agent"
        assert run.graph["nodes"][1]["resolved_agent"] is None
        effect = session.scalar(select(Effect).where(Effect.run_id == run.run_id))
        assert effect.status == "intended"
        assert effect.tenant_id == "tenant-a"

    changed_agent = register_agent(env, output_schema={"type": "string"})
    assert changed_agent.status_code == 409
    assert changed_agent.json()["detail"]["code"] == "immutable_agent_revision"
    assert register_agent(env, revision=2).status_code == 201

    revised = register_workflow(env, nodes + [activity("independent")])
    assert revised.status_code == 201
    assert revised.json()["id"] == workflow["id"]
    assert revised.json()["revision"] == 2
    with env.sessions() as session:
        original = session.get(Run, body["run_id"])
        assert original.workflow_revision == 1
        assert original.pinned["agents"]["agent@1"]["revision"] == 1


@pytest.mark.parametrize(
    ("nodes", "reason"),
    [
        (
            [activity("a", depends_on=["b"]), activity("b", depends_on=["a"])],
            "cycle",
        ),
        ([activity("a"), activity("a")], "duplicate_node"),
        ([activity("a", depends_on=["missing"])], "unknown_node"),
        ([{"id": "a", "type": "activity"}], "missing_agent"),
        ([activity(f"n{index}") for index in range(21)], "too_many_nodes"),
        ([activity(f"n{index}") for index in range(9)], "too_many_parallel_branches"),
        ([activity("a", tools=["mcp:undeclared"])], "undeclared_tool"),
        ([activity("a", agent="malformed")], "malformed_agent_ref"),
        (
            [{"id": "review", "type": "approval", "agent": "agent@1"}],
            "invalid_approval_node",
        ),
    ],
)
def test_invalid_graph_classes(env: Any, nodes: list[dict[str, Any]], reason: str) -> None:
    assert register_agent(env).status_code == 201
    response = register_workflow(env, nodes)
    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert detail["code"] == "invalid_graph"
    assert reason in {issue["reason"] for issue in detail["details"]}
    assert all({"node", "field", "reason"}.issubset(issue) for issue in detail["details"])
    assert env.client.get("/v1/runs", headers=AUTHOR_A).json() == []


def test_invalid_effect_node_is_rejected_by_control(env: Any) -> None:
    register_agent(env)
    identity = Identity("tenant-a", "author-a", frozenset({"author", "operator"}))
    with env.sessions() as session:
        with pytest.raises(HTTPException) as caught:
            ControlPlane(session, env.gateway).register_workflow(
                identity,
                {
                    "name": "invalid-effect",
                    "nodes": [
                        {
                            "id": "publish",
                            "agent": "agent@1",
                            "effect": {"destination": "mock-outbox"},
                        }
                    ],
                    "limits": {"max_cost_usd": 2.5, "max_wall_clock_s": 90000},
                },
            )
    assert caught.value.status_code == 422
    assert "invalid_effect_node" in {
        issue["reason"] for issue in caught.value.detail["details"]
    }


def test_incompatible_ports_and_structured_schema_errors(env: Any) -> None:
    assert register_agent(
        env, "producer", output_schema={"type": "object", "properties": {"value": {"type": "string"}}, "required": ["value"]}
    ).status_code == 201
    assert register_agent(
        env, "consumer", input_schema={"type": "object", "properties": {"value": {"type": "number"}}, "required": ["value"]}
    ).status_code == 201
    response = register_workflow(
        env,
        [activity("produce", agent="producer@1"), activity("consume", agent="consumer@1", depends_on=["produce"])],
    )
    assert response.status_code == 422
    issues = response.json()["detail"]["details"]
    assert any(issue["reason"] == "incompatible_schema" for issue in issues)

    empty = register_workflow(env, [])
    assert empty.status_code == 422
    assert empty.json()["detail"]["code"] == "request_validation_failed"
    assert isinstance(empty.json()["detail"]["details"], list)


def test_run_idempotency_replay_and_conflict(env: Any) -> None:
    register_agent(env)
    workflow = register_workflow(env, [activity()]).json()
    payload = {
        "workflow_id": workflow["id"],
        "revision": 1,
        "inputs": {"topic": "one"},
        "idempotency_key": "create-1",
    }
    first = env.client.post("/v1/runs", headers=AUTHOR_A, json=payload)
    second = env.client.post("/v1/runs", headers=AUTHOR_A, json=payload)
    assert first.status_code == second.status_code == 202
    assert first.json() == second.json()
    assert len(env.gateway.start_calls) == 1

    conflict = env.client.post(
        "/v1/runs", headers=AUTHOR_A, json={**payload, "inputs": {"topic": "two"}}
    )
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "idempotency_conflict"

    header_payload = {"workflow_id": workflow["id"], "revision": 1, "inputs": {}}
    header_first = env.client.post(
        "/v1/runs", headers={**AUTHOR_A, "Idempotency-Key": "header-1"}, json=header_payload
    )
    header_second = env.client.post(
        "/v1/runs", headers={**AUTHOR_A, "Idempotency-Key": "header-1"}, json=header_payload
    )
    assert header_first.json() == header_second.json()
    assert len(env.gateway.start_calls) == 2


def test_tenant_isolation_for_definitions_runs_and_post_routes(env: Any) -> None:
    register_agent(env)
    workflow = register_workflow(env, [activity()]).json()
    run_id = create_run(env, workflow["id"]).json()["run_id"]

    assert env.client.get(f"/v1/runs/{run_id}", headers=AUTHOR_B).status_code == 404
    assert env.client.get(f"/v1/workflows/{workflow['id']}", headers=AUTHOR_B).status_code == 404
    assert env.client.get("/v1/agents/agent", headers=AUTHOR_B).status_code == 404
    assert env.client.get("/v1/runs", headers=AUTHOR_B).json() == []
    decision = env.client.post(
        f"/v1/runs/{run_id}/decisions",
        headers=REVIEWER_B,
        json={"artifact_revision": "art", "decision": "approve"},
    )
    assert decision.status_code == 404
    assert env.client.post(f"/v1/runs/{run_id}/cancel", headers=AUTHOR_B).status_code == 404


def make_waiting_run(
    env: Any,
    *,
    artifact: str = "art-current",
    expires_at: datetime | None = None,
) -> str:
    register_agent(env)
    workflow = register_workflow(
        env, [{"id": "review", "type": "approval"}], name="approval-workflow"
    ).json()
    run_id = create_run(env, workflow["id"]).json()["run_id"]
    with env.sessions() as session:
        run = session.get(Run, run_id)
        run.status = "waiting_for_approval"
        run.artifact_revision = artifact
        run.approval_expires_at = expires_at or datetime.now(timezone.utc) + timedelta(hours=1)
        session.commit()
    return run_id


def decision(env: Any, run_id: str, revision: str, headers: dict[str, str] = REVIEWER_A) -> Any:
    return env.client.post(
        f"/v1/runs/{run_id}/decisions",
        headers=headers,
        json={"artifact_revision": revision, "decision": "approve"},
    )


def test_wrong_role_decision_is_rejected_and_recorded(env: Any) -> None:
    run_id = make_waiting_run(env)
    response = decision(env, run_id, "art-current", OPERATOR_A)
    assert response.status_code == 403
    with env.sessions() as session:
        attempts = list(session.scalars(select(Approval).where(Approval.run_id == run_id)))
        assert len(attempts) == 1
        assert attempts[0].accepted is False
        assert attempts[0].reason == "forbidden"
        assert attempts[0].tenant_id == "tenant-a"
    assert env.gateway.decide_calls == []


def test_stale_decision_is_rejected_without_changing_current_revision(env: Any) -> None:
    run_id = make_waiting_run(env)
    response = decision(env, run_id, "art-old")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "stale_artifact_revision"
    with env.sessions() as session:
        run = session.get(Run, run_id)
        assert run.status == "waiting_for_approval"
        assert run.artifact_revision == "art-current"
        rejected = session.scalar(select(Approval).where(Approval.run_id == run_id))
        assert rejected.accepted is False
        assert rejected.reason == "stale_artifact_revision"


def test_expired_decision_is_rejected_and_run_expires(env: Any) -> None:
    run_id = make_waiting_run(
        env, expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)
    )
    response = decision(env, run_id, "art-current")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "approval_expired"
    with env.sessions() as session:
        assert session.get(Run, run_id).status == "expired"
        rejected = session.scalar(select(Approval).where(Approval.run_id == run_id))
        assert rejected.accepted is False
        assert rejected.reason == "approval_expired"
    assert env.gateway.decide_calls == [
        (run_id, "art-current", "approve", "reviewer-a")
    ]
    assert len(env.gateway.decision_request_ids) == 1
    assert env.gateway.decision_request_ids[0]


def test_exact_decision_is_accepted_and_idempotent(env: Any) -> None:
    run_id = make_waiting_run(env)
    payload = {
        "artifact_revision": "art-current",
        "decision": "approve",
        "idempotency_key": "decision-1",
    }
    first = env.client.post(f"/v1/runs/{run_id}/decisions", headers=REVIEWER_A, json=payload)
    second = env.client.post(f"/v1/runs/{run_id}/decisions", headers=REVIEWER_A, json=payload)
    assert first.status_code == second.status_code == 202
    assert first.json() == second.json()
    assert env.gateway.decide_calls == [
        (run_id, "art-current", "approve", "reviewer-a")
    ]
    with env.sessions() as session:
        accepted = list(session.scalars(select(Approval).where(Approval.run_id == run_id)))
        assert len(accepted) == 1
        assert accepted[0].accepted is True
        assert accepted[0].actor == "reviewer-a"
        decision_events = list(session.scalars(select(Event).where(Event.run_id == run_id, Event.type == "approval.decided")))
        assert len(decision_events) == 1


def test_self_approval_is_denied_by_default(env: Any) -> None:
    run_id = make_waiting_run(env)
    identity = Identity("tenant-a", "author-a", frozenset({"reviewer", "operator"}))
    with env.sessions() as session:
        control = ControlPlane(session, env.gateway)
        with pytest.raises(HTTPException) as caught:
            control.decide(
                identity,
                run_id,
                DecisionCreation(artifact_revision="art-current", decision="approve"),
            )
        assert caught.value.status_code == 403
        assert caught.value.detail["code"] == "self_approval_denied"
        rejected = session.scalar(select(Approval).where(Approval.run_id == run_id))
        assert rejected.accepted is False


def test_inspector_events_cancellation_and_compensation(env: Any) -> None:
    register_agent(env)
    workflow = register_workflow(
        env,
        [activity(effect={"destination": "mock-outbox", "operation": "publish"})],
    ).json()
    run_id = create_run(env, workflow["id"]).json()["run_id"]
    with env.sessions() as session:
        run = session.get(Run, run_id)
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        effect.status = "confirmed"
        effect.receipt_ref = "receipt-1"
        session.add(
            NodeAttempt(
                run_id=run_id,
                tenant_id="tenant-a",
                node_id="work",
                ordinal=1,
                lease_id=f"lease-{uuid4().hex}",
                status="succeeded",
                input_ref="memory://input",
                output_ref="memory://output",
                output_hash="abc123",
                input_manifest={"optional": {"state": "missing_optional"}},
                output={"value": "done"},
            )
        )
        session.add(
            Approval(
                run_id=run_id,
                tenant_id="tenant-a",
                artifact_revision="art-current",
                actor="reviewer-a",
                role="reviewer",
                decision="approve",
                accepted=True,
                expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
            )
        )
        run.cost_spent = 0.25
        run.last_event_seq = 2
        run.projection_seq = 1
        session.add(
            Event(
                event_id="evt-test-2",
                run_id=run_id,
                tenant_id="tenant-a",
                seq=2,
                schema_version=1,
                type="node.succeeded",
                trace_id="trace-2",
                payload={"node": "work", "output_hash": "abc123"},
            )
        )
        session.commit()

    inspected = env.client.get(f"/v1/runs/{run_id}", headers=OPERATOR_A)
    assert inspected.status_code == 200, inspected.text
    view = inspected.json()
    assert view["completed_nodes"] == ["work"]
    assert view["nodes"][0]["attempts"] == 1
    assert view["nodes"][0]["output_ref"] == "memory://output"
    assert view["nodes"][0]["attempt_history"][0]["output_hash"] == "abc123"
    assert view["nodes"][0]["input_manifest"]["optional"]["state"] == "missing_optional"
    assert view["cost"]["spent_usd"] == 0.25
    assert view["projection"]["last_event_seq"] == 2
    assert view["projection"]["projected_event_seq"] == 1
    assert view["projection"]["lag_ms"] >= 0
    assert view["effects"][0]["receipt_ref"] == "receipt-1"
    assert view["approvals"][0]["actor"] == "reviewer-a"
    assert view["compensation_required"] == []

    first_cancel = env.client.post(f"/v1/runs/{run_id}/cancel", headers=OPERATOR_A)
    second_cancel = env.client.post(f"/v1/runs/{run_id}/cancel", headers=OPERATOR_A)
    assert first_cancel.status_code == 202
    assert second_cancel.status_code == 200
    assert first_cancel.json()["status"] == second_cancel.json()["status"] == "cancelled"
    assert len(first_cancel.json()["compensation_required"]) == 1
    assert env.gateway.cancel_calls == [run_id]
    compensated = env.client.get(f"/v1/runs/{run_id}", headers=OPERATOR_A).json()
    assert compensated["compensation_required"][0]["receipt_ref"] == "receipt-1"
    assert compensated["projection"]["last_event_seq"] == 3
    assert compensated["projection"]["projected_event_seq"] == 1
    assert compensated["projection"]["lag_ms"] >= 0

    events = env.client.get(f"/v1/runs/{run_id}/events", headers=OPERATOR_A).json()
    assert [event["seq"] for event in events] == [1, 2, 3]
    assert all(event["schema_version"] == 1 and event["trace_id"] for event in events)
    after = env.client.get(
        f"/v1/runs/{run_id}/events?after_seq=2", headers=OPERATOR_A
    ).json()
    assert [event["seq"] for event in after] == [3]


def test_reconciliation_validation_resolution_and_replay(env: Any) -> None:
    register_agent(env)
    workflow = register_workflow(
        env,
        [activity(effect={"destination": "unknown", "operation": "publish", "mode": "non_confirmable"})],
    ).json()
    run_id = create_run(env, workflow["id"]).json()["run_id"]
    with env.sessions() as session:
        run = session.get(Run, run_id)
        run.status = "needs_reconciliation"
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        effect.status = "uncertain"
        effect_key = effect.effect_key
        session.commit()

    invalid = env.client.post(
        f"/v1/runs/{run_id}/reconcile",
        headers=OPERATOR_A,
        json={"effect_key": effect_key, "resolution": "confirmed"},
    )
    assert invalid.status_code == 422
    payload = {
        "effect_key": effect_key,
        "resolution": "confirmed",
        "evidence": "receipt-123",
        "idempotency_key": "reconcile-1",
    }
    resolved = env.client.post(
        f"/v1/runs/{run_id}/reconcile", headers=OPERATOR_A, json=payload
    )
    replayed = env.client.post(
        f"/v1/runs/{run_id}/reconcile", headers=OPERATOR_A, json=payload
    )
    assert resolved.status_code == replayed.status_code == 202
    assert resolved.json() == replayed.json()
    assert env.gateway.reconcile_calls == [
        (run_id, effect_key, "confirmed", "receipt-123", None)
    ]
    with env.sessions() as session:
        effect = session.scalar(select(Effect).where(Effect.effect_key == effect_key))
        assert effect.status == "reconciled"
        assert effect.evidence == "receipt-123"


def test_rerun_creates_linked_fresh_run(env: Any) -> None:
    register_agent(env)
    workflow = register_workflow(env, [activity()]).json()
    original_id = create_run(env, workflow["id"], inputs={"version": 1}).json()["run_id"]
    active_rerun = env.client.post(
        f"/v1/runs/{original_id}/rerun", headers=OPERATOR_A, json={"inputs": {"version": 2}}
    )
    assert active_rerun.status_code == 409
    with env.sessions() as session:
        original = session.get(Run, original_id)
        original.status = "succeeded"
        original.finished_at = datetime.now(timezone.utc)
        session.commit()
    rerun = env.client.post(
        f"/v1/runs/{original_id}/rerun",
        headers=OPERATOR_A,
        json={"inputs": {"version": 2}, "idempotency_key": "rerun-1"},
    )
    assert rerun.status_code == 202, rerun.text
    assert rerun.json()["run_id"] != original_id
    assert rerun.json()["parent_run_id"] == original_id
    new_view = env.client.get(f"/v1/runs/{rerun.json()['run_id']}", headers=OPERATOR_A).json()
    assert new_view["inputs"] == {"version": 2}
    assert new_view["parent_run_id"] == original_id
    assert new_view["artifact_revision"] is None
    assert new_view["approvals"] == []


def test_all_launch_budget_rejections_are_atomic(env: Any) -> None:
    register_agent(env, "costly", estimated_cost=0.75)
    cost_workflow = register_workflow(
        env,
        [activity("one", agent="costly@1"), activity("two", agent="costly@1")],
        name="cost-limit",
        limits={"max_cost_usd": 1.0, "max_wall_clock_s": 90000},
    ).json()
    cost_rejected = create_run(env, cost_workflow["id"])
    assert cost_rejected.status_code == 422
    assert cost_rejected.json()["detail"]["code"] == "budget_exceeded"
    assert cost_rejected.json()["detail"]["details"]["estimated_cost_usd"] == 1.5

    register_agent(env, "slow", max_wall_clock=120)
    wall_workflow = register_workflow(
        env,
        [activity(agent="slow@1")],
        name="wall-limit",
        limits={"max_cost_usd": 2.5, "max_wall_clock_s": 60},
    ).json()
    wall_rejected = create_run(env, wall_workflow["id"])
    assert wall_rejected.status_code == 422
    assert wall_rejected.json()["detail"]["code"] == "budget_exceeded"
    with env.sessions() as session:
        assert list(session.scalars(select(Run))) == []
    assert env.gateway.start_calls == []

    register_agent(env)
    existing_workflow = register_workflow(
        env,
        [activity()],
        name="existing-reservation",
        limits={"max_cost_usd": 60.0, "max_wall_clock_s": 90000},
    ).json()
    existing = create_run(env, existing_workflow["id"])
    assert existing.status_code == 202
    tenant_workflow = register_workflow(
        env,
        [activity()],
        name="tenant-limit",
        limits={"max_cost_usd": 50.0, "max_wall_clock_s": 90000},
    ).json()
    tenant_rejected = create_run(env, tenant_workflow["id"])
    assert tenant_rejected.status_code == 422
    assert tenant_rejected.json()["detail"]["code"] == "budget_exceeded"
    assert tenant_rejected.json()["detail"]["details"] == {
        "reserved_usd": 60.0,
        "requested_usd": 50.0,
    }
    with env.sessions() as session:
        assert len(list(session.scalars(select(Run)))) == 1
    assert env.gateway.start_calls == [existing.json()["run_id"]]

    # Terminal runs release their reservation and do not block a new launch.
    with env.sessions() as session:
        run = session.get(Run, existing.json()["run_id"])
        run.status = "succeeded"
        run.finished_at = datetime.now(timezone.utc)
        session.commit()
    accepted = create_run(env, tenant_workflow["id"])
    assert accepted.status_code == 202
    assert len(env.gateway.start_calls) == 2
