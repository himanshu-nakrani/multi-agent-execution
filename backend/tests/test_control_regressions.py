from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Iterator
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select, update
from sqlalchemy.orm import Session, sessionmaker

from app.contracts import hash_value
from app.db import Base, get_db
from app.events import append_event
from app.execution import ExecutionError
from app.models import Effect, Event, IdempotencyRecord, NodeAttempt, Run, TenantBudget
from app.projection import build_run_view, rebuild_projection
from app.routes import router

AUTHOR = {"Authorization": "Bearer demo-author-a"}
OPERATOR = {"Authorization": "Bearer demo-operator-a"}
REVIEWER = {"Authorization": "Bearer demo-reviewer-a"}
OBJECT_SCHEMA = {"type": "object", "properties": {}}


class RegressionGateway:
    """Small transactional gateway with natural request-ID deduplication."""

    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self.session_factory = session_factory
        self.start_calls: list[str] = []
        self.started_run_ids: list[str] = []
        self.decide_calls: list[tuple[Any, ...]] = []
        self.cancel_calls: list[tuple[Any, ...]] = []
        self.reconcile_calls: list[tuple[Any, ...]] = []
        self.hold_queued = False
        self._condition = threading.Condition()
        self._inflight: set[str] = set()
        self._completed: set[str] = set()
        self._errors: dict[str, Exception] = {}

    def _execute(self, request_id: str | None, operation: Any) -> None:
        key = request_id or f"anonymous-{uuid4().hex}"
        with self._condition:
            while key in self._inflight:
                self._condition.wait(timeout=5)
            if key in self._completed:
                error = self._errors.get(key)
                if error is not None:
                    raise error
                return
            self._inflight.add(key)
        try:
            operation()
        except Exception as exc:
            with self._condition:
                self._errors[key] = exc
            raise
        finally:
            with self._condition:
                self._inflight.discard(key)
                self._completed.add(key)
                self._condition.notify_all()

    def start_run(self, run_id: str) -> None:
        self.start_calls.append(run_id)
        if self.hold_queued:
            return
        with self.session_factory() as session:
            claimed = session.execute(
                update(Run)
                .where(Run.run_id == run_id, Run.status == "queued")
                .values(status="running", started_at=datetime.now(timezone.utc))
            )
            if claimed.rowcount == 1:
                self.started_run_ids.append(run_id)
                session.commit()
            else:
                session.rollback()

    def decide(
        self,
        run_id: str,
        artifact_revision: str,
        decision: str,
        actor: str,
        *,
        request_id: str | None = None,
    ) -> None:
        self.decide_calls.append((run_id, artifact_revision, decision, actor, request_id))

        def apply() -> None:
            with self.session_factory() as session:
                run = session.get(Run, run_id)
                expires_at = run.approval_expires_at
                if expires_at is not None and expires_at.tzinfo is None:
                    expires_at = expires_at.replace(tzinfo=timezone.utc)
                if run.status == "expired":
                    raise ExecutionError(409, "approval_expired", "The approval wait has expired")
                if run.status != "waiting_for_approval":
                    raise ExecutionError(409, "approval_not_waiting", "The run is not waiting")
                if expires_at is not None and expires_at <= datetime.now(timezone.utc):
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
                    append_event(session, run, "approval.expired", projection="always")
                    session.commit()
                    raise ExecutionError(409, "approval_expired", "The approval wait has expired")
                if artifact_revision != run.artifact_revision:
                    raise ExecutionError(409, "stale_artifact_revision", "Stale artifact")
                run.status = "running" if decision == "approve" else "rejected"
                run.approval_expires_at = None
                session.add(
                    NodeAttempt(
                        run_id=run_id,
                        tenant_id=run.tenant_id,
                        node_id="review",
                        ordinal=99,
                        lease_id=f"decision-{uuid4().hex}",
                        status="succeeded" if decision == "approve" else "rejected",
                    )
                )
                append_event(session, run, "approval.decided", projection="always")
                session.commit()

        self._execute(request_id, apply)

    def cancel(self, run_id: str, *, request_id: str | None = None) -> None:
        self.cancel_calls.append((run_id, request_id))

        def apply() -> None:
            with self.session_factory() as session:
                run = session.get(Run, run_id)
                if run.status in {"succeeded", "failed", "cancelled", "expired", "rejected", "abandoned"}:
                    return
                run.status = "cancelled"
                run.cancel_requested = True
                run.finished_at = datetime.now(timezone.utc)
                append_event(session, run, "run.cancelled", projection="always")
                session.commit()

        self._execute(request_id, apply)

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
        self.reconcile_calls.append(
            (run_id, effect_key, resolution, evidence, reason, actor, request_id)
        )

        def apply() -> None:
            with self.session_factory() as session:
                run = session.get(Run, run_id)
                effect = session.scalar(
                    select(Effect).where(
                        Effect.run_id == run_id, Effect.effect_key == effect_key
                    )
                )
                current = (
                    "confirmed"
                    if effect.status in {"confirmed", "reconciled"}
                    else "abandoned"
                    if effect.status == "abandoned"
                    else None
                )
                if current == resolution:
                    return
                if current is not None or effect.status != "uncertain":
                    raise ExecutionError(409, "effect_not_uncertain", "Effect is not uncertain")
                effect.status = "reconciled" if resolution == "confirmed" else "abandoned"
                effect.evidence = evidence if resolution == "confirmed" else reason
                run.status = "running" if resolution == "confirmed" else "abandoned"
                append_event(session, run, "effect.reconciled", projection="always")
                session.commit()

        self._execute(request_id, apply)

    def recover(self) -> None:
        pass


@pytest.fixture()
def env(tmp_path: Any) -> Iterator[Any]:
    engine = create_engine(
        f"sqlite:///{tmp_path / 'control-regressions.db'}",
        connect_args={"check_same_thread": False, "timeout": 5},
        pool_pre_ping=True,
    )
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, class_=Session, expire_on_commit=False)
    gateway = RegressionGateway(sessions)
    app = FastAPI()
    app.state.gateway = gateway
    app.include_router(router)

    def override_db() -> Iterator[Session]:
        with sessions() as session:
            yield session

    app.dependency_overrides[get_db] = override_db
    with TestClient(app, raise_server_exceptions=False) as client:
        yield SimpleNamespace(client=client, sessions=sessions, gateway=gateway, engine=engine)
    Base.metadata.drop_all(engine)
    engine.dispose()


def register_agent(env: Any, *, agent_id: str = "agent", estimated_cost: float = 0.01) -> Any:
    return env.client.post(
        "/v1/agents",
        headers=AUTHOR,
        json={
            "id": agent_id,
            "revision": 1,
            "input_schema": OBJECT_SCHEMA,
            "output_schema": OBJECT_SCHEMA,
            "tool_allowlist": [],
            "resource_limits": {
                "estimated_cost_usd": estimated_cost,
                "max_wall_clock_s": 60,
                "model": "mock",
                "tokens_in": 10,
                "tokens_out": 10,
            },
        },
    )


def register_workflow(
    env: Any,
    *,
    name: str = "workflow",
    nodes: list[dict[str, Any]] | None = None,
    limits: dict[str, Any] | None = None,
    key: str | None = None,
) -> Any:
    headers = dict(AUTHOR)
    if key is not None:
        headers["Idempotency-Key"] = key
    return env.client.post(
        "/v1/workflows",
        headers=headers,
        json={
            "name": name,
            "nodes": nodes or [{"id": "work", "agent": "agent@1"}],
            "limits": limits or {"max_cost_usd": 2.5, "max_wall_clock_s": 90000},
        },
    )


def launch(env: Any, workflow: dict[str, Any], key: str) -> Any:
    return env.client.post(
        "/v1/runs",
        headers={**AUTHOR, "Idempotency-Key": key},
        json={"workflow_id": workflow["id"], "revision": workflow["revision"], "inputs": {}},
    )


def waiting_run(env: Any, *, expired: bool = False) -> tuple[str, str]:
    assert register_agent(env).status_code == 201
    workflow = register_workflow(
        env, name="approval", nodes=[{"id": "review", "type": "approval"}]
    ).json()
    run_id = launch(env, workflow, "launch-approval").json()["run_id"]
    artifact = "art-current"
    with env.sessions() as session:
        run = session.get(Run, run_id)
        run.status = "waiting_for_approval"
        run.artifact_revision = artifact
        run.approval_expires_at = datetime.now(timezone.utc) + (
            timedelta(seconds=-1) if expired else timedelta(hours=1)
        )
        session.add(
            NodeAttempt(
                run_id=run_id,
                tenant_id=run.tenant_id,
                node_id="review",
                ordinal=1,
                lease_id=f"waiting-{uuid4().hex}",
                status="waiting",
            )
        )
        session.commit()
    return run_id, artifact


def uncertain_run(env: Any) -> tuple[str, str]:
    assert register_agent(env).status_code in {200, 201}
    workflow = register_workflow(
        env,
        name="effect",
        nodes=[
            {
                "id": "publish",
                "agent": "agent@1",
                "effect": {"destination": "unknown", "operation": "publish"},
            }
        ],
    ).json()
    run_id = launch(env, workflow, "launch-effect").json()["run_id"]
    with env.sessions() as session:
        run = session.get(Run, run_id)
        run.status = "needs_reconciliation"
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        effect.status = "uncertain"
        effect_key = effect.effect_key
        session.commit()
    return run_id, effect_key


def six_way(call: Any) -> list[Any]:
    barrier = threading.Barrier(6)

    def submit(_: int) -> Any:
        barrier.wait()
        return call()

    with ThreadPoolExecutor(max_workers=6) as pool:
        return list(pool.map(submit, range(6)))


def test_six_way_agent_registration_replays_one_revision(env: Any) -> None:
    payload = {
        "id": "agent",
        "revision": 1,
        "input_schema": OBJECT_SCHEMA,
        "output_schema": OBJECT_SCHEMA,
        "tool_allowlist": [],
        "resource_limits": {"estimated_cost_usd": 0.01, "max_wall_clock_s": 60},
    }
    responses = six_way(
        lambda: env.client.post(
            "/v1/agents", headers={**AUTHOR, "Idempotency-Key": "agent-race"}, json=payload
        )
    )
    assert [response.status_code for response in responses] == [201] * 6
    assert len({response.text for response in responses}) == 1
    with env.sessions() as session:
        assert session.scalar(select(func.count(Run.run_id))) == 0
        assert session.scalar(select(func.count(IdempotencyRecord.id))) == 1
    conflict = env.client.post(
        "/v1/agents",
        headers={**AUTHOR, "Idempotency-Key": "agent-race"},
        json={**payload, "tool_allowlist": ["mcp:other"]},
    )
    assert conflict.status_code == 409


def test_six_way_workflow_registration_replays_one_revision(env: Any) -> None:
    assert register_agent(env).status_code == 201
    responses = six_way(lambda: register_workflow(env, name="race", key="workflow-race"))
    assert [response.status_code for response in responses] == [201] * 6
    bodies = [response.json() for response in responses]
    assert len({(body["id"], body["revision"], body["graph_hash"]) for body in bodies}) == 1
    with env.sessions() as session:
        from app.models import WorkflowDefinition

        rows = list(session.scalars(select(WorkflowDefinition)))
        assert len(rows) == 1
        assert session.scalar(select(func.count(IdempotencyRecord.id))) == 1
    conflict = register_workflow(
        env,
        name="race",
        nodes=[{"id": "different", "agent": "agent@1"}],
        key="workflow-race",
    )
    assert conflict.status_code == 409


def test_six_way_decision_race_replays_winner_and_request_id(env: Any) -> None:
    run_id, artifact = waiting_run(env)
    payload = {"artifact_revision": artifact, "decision": "approve"}
    responses = six_way(
        lambda: env.client.post(
            f"/v1/runs/{run_id}/decisions",
            headers={**REVIEWER, "Idempotency-Key": "decision-race"},
            json=payload,
        )
    )
    assert [response.status_code for response in responses] == [202] * 6
    assert len({response.text for response in responses}) == 1
    assert len({call[-1] for call in env.gateway.decide_calls}) == 1
    with env.sessions() as session:
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "approval.decided"
            )
        ) == 1
        assert session.scalar(select(func.count(IdempotencyRecord.id))) == 2


def test_pending_decision_claim_recovers_without_exposing_status_zero(env: Any) -> None:
    run_id, artifact = waiting_run(env)
    payload = {"artifact_revision": artifact, "decision": "approve"}
    key = "decision-pending"
    with env.sessions() as session:
        session.add(
            IdempotencyRecord(
                tenant_id="tenant-a",
                operation=f"run.decision:{run_id}",
                key=key,
                request_hash=hash_value(payload),
                response_status=0,
                response_body={},
                claim_actor="reviewer-a",
            )
        )
        session.commit()
    headers = {**REVIEWER, "Idempotency-Key": key}
    first = env.client.post(
        f"/v1/runs/{run_id}/decisions", headers=headers, json=payload
    )
    second = env.client.post(
        f"/v1/runs/{run_id}/decisions", headers=headers, json=payload
    )
    assert first.status_code == second.status_code == 202
    assert first.json() == second.json()
    assert len(env.gateway.decide_calls) == 1
    with env.sessions() as session:
        record = session.scalar(
            select(IdempotencyRecord).where(IdempotencyRecord.key == key)
        )
        assert record.response_status == 202


def test_six_way_cancel_race_preserves_terminal_replay(env: Any) -> None:
    run_id, _ = waiting_run(env)
    responses = six_way(
        lambda: env.client.post(
            f"/v1/runs/{run_id}/cancel",
            headers={**OPERATOR, "Idempotency-Key": "cancel-race"},
        )
    )
    assert all(response.status_code in {200, 202} for response in responses)
    assert not any(response.status_code == 500 for response in responses)
    assert len({call[-1] for call in env.gateway.cancel_calls}) == 1
    with env.sessions() as session:
        assert session.get(Run, run_id).status == "cancelled"
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "run.cancelled"
            )
        ) == 1
    replay = env.client.post(
        f"/v1/runs/{run_id}/cancel",
        headers={**OPERATOR, "Idempotency-Key": "cancel-race"},
    )
    assert replay.status_code == 200
    assert replay.json()["status"] == "cancelled"


def test_six_way_reconcile_race_replays_winner_and_actor(env: Any) -> None:
    run_id, effect_key = uncertain_run(env)
    payload = {
        "effect_key": effect_key,
        "resolution": "confirmed",
        "evidence": "receipt-1",
    }
    responses = six_way(
        lambda: env.client.post(
            f"/v1/runs/{run_id}/reconcile",
            headers={**OPERATOR, "Idempotency-Key": "reconcile-race"},
            json=payload,
        )
    )
    assert [response.status_code for response in responses] == [202] * 6
    assert len({response.text for response in responses}) == 1
    assert len({call[-1] for call in env.gateway.reconcile_calls}) == 1
    assert {call[-2] for call in env.gateway.reconcile_calls} == {"operator-a"}
    with env.sessions() as session:
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "effect.reconciled"
            )
        ) == 1


def test_sequential_key_reuse_after_early_200s(env: Any) -> None:
    first_agent = register_agent(env)
    assert first_agent.status_code == 201
    # Use the same canonical registration payload for the early existing-row path.
    payload = {
        "id": "agent",
        "revision": 1,
        "input_schema": OBJECT_SCHEMA,
        "output_schema": OBJECT_SCHEMA,
        "tool_allowlist": [],
        "resource_limits": {
            "estimated_cost_usd": 0.01,
            "max_wall_clock_s": 60,
            "model": "mock",
            "tokens_in": 10,
            "tokens_out": 10,
        },
    }
    early_agent = env.client.post(
        "/v1/agents", headers={**AUTHOR, "Idempotency-Key": "agent-early"}, json=payload
    )
    replay_agent = env.client.post(
        "/v1/agents", headers={**AUTHOR, "Idempotency-Key": "agent-early"}, json=payload
    )
    assert early_agent.status_code == replay_agent.status_code == 200
    assert early_agent.json() == replay_agent.json()
    assert env.client.post(
        "/v1/agents",
        headers={**AUTHOR, "Idempotency-Key": "agent-early"},
        json={**payload, "tool_allowlist": ["mcp:changed"]},
    ).status_code == 409

    first_workflow = register_workflow(env, name="early-workflow")
    assert first_workflow.status_code == 201
    early_workflow = register_workflow(env, name="early-workflow", key="workflow-early")
    replay_workflow = register_workflow(env, name="early-workflow", key="workflow-early")
    assert early_workflow.status_code == replay_workflow.status_code == 200
    assert early_workflow.json() == replay_workflow.json()
    assert register_workflow(
        env,
        name="early-workflow",
        nodes=[{"id": "other", "agent": "agent@1"}],
        key="workflow-early",
    ).status_code == 409

    run_id, effect_key = uncertain_run(env)
    with env.sessions() as session:
        effect = session.scalar(select(Effect).where(Effect.effect_key == effect_key))
        effect.status = "reconciled"
        effect.evidence = "receipt-1"
        session.commit()
    payload = {"effect_key": effect_key, "resolution": "confirmed", "evidence": "receipt-1"}
    early = env.client.post(
        f"/v1/runs/{run_id}/reconcile",
        headers={**OPERATOR, "Idempotency-Key": "reconcile-early"},
        json=payload,
    )
    replay = env.client.post(
        f"/v1/runs/{run_id}/reconcile",
        headers={**OPERATOR, "Idempotency-Key": "reconcile-early"},
        json=payload,
    )
    assert early.status_code == replay.status_code == 200
    assert early.json() == replay.json()
    assert env.client.post(
        f"/v1/runs/{run_id}/reconcile",
        headers={**OPERATOR, "Idempotency-Key": "reconcile-early"},
        json={**payload, "evidence": "different"},
    ).status_code == 409


def test_conflicting_registration_key_races_return_409(env: Any) -> None:
    base = {
        "id": "agent",
        "revision": 1,
        "input_schema": OBJECT_SCHEMA,
        "output_schema": OBJECT_SCHEMA,
        "tool_allowlist": [],
        "resource_limits": {"estimated_cost_usd": 0.01, "max_wall_clock_s": 60},
    }
    barrier = threading.Barrier(2)

    def submit_agent(payload: dict[str, Any]) -> Any:
        barrier.wait()
        return env.client.post(
            "/v1/agents", headers={**AUTHOR, "Idempotency-Key": "agent-conflict"}, json=payload
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(
            pool.map(submit_agent, (base, {**base, "tool_allowlist": ["mcp:other"]}))
        )
    assert sorted(response.status_code for response in responses) == [201, 409]

    workflow_barrier = threading.Barrier(2)

    def submit_workflow(nodes: list[dict[str, Any]]) -> Any:
        workflow_barrier.wait()
        return register_workflow(env, name="conflict", nodes=nodes, key="workflow-conflict")

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(
            pool.map(
                submit_workflow,
                (
                    [{"id": "one", "agent": "agent@1"}],
                    [{"id": "two", "agent": "agent@1"}],
                ),
            )
        )
    assert sorted(response.status_code for response in responses) == [201, 409]


def test_conflicting_decision_and_reconciliation_keys_have_one_winner(env: Any) -> None:
    run_id, artifact = waiting_run(env)
    barrier = threading.Barrier(2)

    def submit_decision(decision: str) -> Any:
        barrier.wait()
        return env.client.post(
            f"/v1/runs/{run_id}/decisions",
            headers={**REVIEWER, "Idempotency-Key": "decision-conflict"},
            json={"artifact_revision": artifact, "decision": decision},
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(submit_decision, ("approve", "reject")))
    assert sorted(response.status_code for response in responses) == [202, 409]

    run_id, effect_key = uncertain_run(env)
    barrier = threading.Barrier(2)

    def submit_reconciliation(resolution: str) -> Any:
        barrier.wait()
        payload = {"effect_key": effect_key, "resolution": resolution}
        if resolution == "confirmed":
            payload["evidence"] = "receipt"
        else:
            payload["reason"] = "duplicate"
        return env.client.post(
            f"/v1/runs/{run_id}/reconcile",
            headers={**OPERATOR, "Idempotency-Key": "reconcile-conflict"},
            json=payload,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(submit_reconciliation, ("confirmed", "abandoned")))
    assert sorted(response.status_code for response in responses) == [202, 409]


def test_atomic_budget_across_different_keys(env: Any) -> None:
    assert register_agent(env).status_code == 201
    workflow = register_workflow(
        env,
        name="budget",
        limits={"max_cost_usd": 60.0, "max_wall_clock_s": 90000},
    ).json()
    barrier = threading.Barrier(2)

    def submit(key: str) -> Any:
        barrier.wait()
        return launch(env, workflow, key)

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(submit, ("budget-a", "budget-b")))
    assert sorted(response.status_code for response in responses) == [202, 422]
    assert sum(response.status_code == 202 for response in responses) == 1
    with env.sessions() as session:
        assert session.scalar(select(func.count(Run.run_id))) == 1
        assert session.scalar(select(TenantBudget.reserved_usd)) == pytest.approx(60.0)
    assert len(env.gateway.start_calls) == 1


def test_queued_replay_retries_idempotent_start(env: Any) -> None:
    assert register_agent(env).status_code == 201
    workflow = register_workflow(env, name="queued").json()
    env.gateway.hold_queued = True
    first = launch(env, workflow, "queued-key")
    second = launch(env, workflow, "queued-key")
    assert first.status_code == second.status_code == 202
    run_id = first.json()["run_id"]
    assert env.gateway.start_calls == [run_id, run_id]
    env.gateway.hold_queued = False
    third = launch(env, workflow, "queued-key")
    fourth = launch(env, workflow, "queued-key")
    assert third.status_code == fourth.status_code == 202
    assert env.gateway.start_calls == [run_id, run_id, run_id]
    assert env.gateway.started_run_ids == [run_id]


@pytest.mark.parametrize("status", ["failed", "cancelled", "expired", "rejected", "abandoned"])
def test_non_succeeded_terminal_compensation_matches_projection(env: Any, status: str) -> None:
    run_id, effect_key = uncertain_run(env)
    with env.sessions() as session:
        run = session.get(Run, run_id)
        run.status = status
        effect = session.scalar(select(Effect).where(Effect.effect_key == effect_key))
        effect.status = "confirmed"
        effect.receipt_ref = "receipt-compensation"
        session.commit()
        projected = build_run_view(session, run_id, "tenant-a")
    inspected = env.client.get(f"/v1/runs/{run_id}", headers=OPERATOR).json()
    assert inspected["compensation_required"] == projected["compensation_required"]
    assert inspected["compensation_required"][0]["effect_key"] == effect_key


def test_reconciliation_trims_and_rejects_whitespace_before_gateway(env: Any) -> None:
    run_id, effect_key = uncertain_run(env)
    for payload in (
        {"effect_key": effect_key, "resolution": "confirmed", "evidence": " \t "},
        {"effect_key": effect_key, "resolution": "abandoned", "reason": "\n"},
    ):
        response = env.client.post(
            f"/v1/runs/{run_id}/reconcile", headers=OPERATOR, json=payload
        )
        assert response.status_code == 422
    assert env.gateway.reconcile_calls == []
    response = env.client.post(
        f"/v1/runs/{run_id}/reconcile",
        headers=OPERATOR,
        json={
            "effect_key": effect_key,
            "resolution": "confirmed",
            "evidence": "  receipt-trimmed  ",
        },
    )
    assert response.status_code == 202
    assert env.gateway.reconcile_calls[0][3] == "receipt-trimmed"
    assert env.gateway.reconcile_calls[0][-2] == "operator-a"


@pytest.mark.parametrize(
    "payload",
    [
        {"resolution": "confirmed", "evidence": "receipt", "reason": ""},
        {"resolution": "abandoned", "reason": "operator decision", "evidence": ""},
    ],
)
def test_irrelevant_empty_reconciliation_field_is_ignored(env: Any, payload: dict[str, Any]) -> None:
    run_id, effect_key = uncertain_run(env)
    response = env.client.post(
        f"/v1/runs/{run_id}/reconcile",
        headers=OPERATOR,
        json={"effect_key": effect_key, **payload},
    )
    assert response.status_code == 202, response.text
    assert response.json()["resolution"] == payload["resolution"]


def test_decision_replay_still_requires_reviewer(env: Any) -> None:
    run_id, artifact = waiting_run(env)
    payload = {"artifact_revision": artifact, "decision": "approve"}
    headers = {**REVIEWER, "Idempotency-Key": "decision-auth-replay"}
    accepted = env.client.post(f"/v1/runs/{run_id}/decisions", headers=headers, json=payload)
    assert accepted.status_code == 202, accepted.text

    forbidden = env.client.post(
        f"/v1/runs/{run_id}/decisions",
        headers={**OPERATOR, "Idempotency-Key": "decision-auth-replay"},
        json=payload,
    )
    assert forbidden.status_code == 403
    assert forbidden.json()["detail"]["code"] == "forbidden"
    assert len(env.gateway.decide_calls) == 1


def test_inspector_exposes_cancel_requested(env: Any) -> None:
    run_id, _ = waiting_run(env)
    before = env.client.get(f"/v1/runs/{run_id}", headers=OPERATOR)
    assert before.status_code == 200
    assert before.json()["cancel_requested"] is False

    cancelled = env.client.post(
        f"/v1/runs/{run_id}/cancel",
        headers={**OPERATOR, "Idempotency-Key": "inspector-cancel-field"},
    )
    assert cancelled.status_code == 202, cancelled.text
    after = env.client.get(f"/v1/runs/{run_id}", headers=OPERATOR)
    assert after.status_code == 200
    assert after.json()["status"] == "cancelled"
    assert after.json()["cancel_requested"] is True


def test_expiry_attempt_and_projection_rebuild_remain_expired(env: Any) -> None:
    run_id, artifact = waiting_run(env, expired=True)
    payload = {"artifact_revision": artifact, "decision": "approve"}
    headers = {**REVIEWER, "Idempotency-Key": "expiry-once"}
    response = env.client.post(
        f"/v1/runs/{run_id}/decisions", headers=headers, json=payload
    )
    replay = env.client.post(
        f"/v1/runs/{run_id}/decisions", headers=headers, json=payload
    )
    assert response.status_code == replay.status_code == 409
    assert response.json() == replay.json()
    assert response.json()["detail"]["code"] == "approval_expired"
    assert len(env.gateway.decide_calls) == 1
    with env.sessions() as session:
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert attempt.status == "expired"
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "approval.expired"
            )
        ) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "approval.rejected"
            )
        ) == 1
        record = session.scalar(
            select(IdempotencyRecord).where(IdempotencyRecord.key == "expiry-once")
        )
        assert record.response_status == 409
        rebuilt = rebuild_projection(session, run_id)
        assert rebuilt["status"] == "expired"
        assert session.get(Run, run_id).status == "expired"


def test_offset_pages_are_stable_and_validated(env: Any) -> None:
    assert register_agent(env).status_code == 201
    workflow = register_workflow(env, name="pages").json()
    run_ids = [launch(env, workflow, f"page-{index}").json()["run_id"] for index in range(3)]
    timestamp = datetime.now(timezone.utc)
    with env.sessions() as session:
        for run_id in run_ids:
            run = session.get(Run, run_id)
            run.created_at = timestamp
            session.commit()
    expected = sorted(run_ids, reverse=True)
    first = env.client.get("/v1/runs?limit=2&offset=0", headers=AUTHOR).json()
    second = env.client.get("/v1/runs?limit=2&offset=2", headers=AUTHOR).json()
    assert [row["run_id"] for row in first] == expected[:2]
    assert [row["run_id"] for row in second] == expected[2:]
    assert env.client.get("/v1/runs?offset=-1", headers=AUTHOR).status_code == 422
    assert env.client.get("/v1/runs?limit=0", headers=AUTHOR).status_code == 422
