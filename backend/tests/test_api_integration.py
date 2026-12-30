"""End-to-end HTTP tests using the real control plane and local adapter."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Iterator

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker

from app.db import Base, get_db
from app.execution import LocalEngine
from app.models import Approval, CostLedger, Effect, Event, OutboxEntry, Run
from app.routes import router

AUTHOR = {"Authorization": "Bearer demo-author-a"}
OPERATOR = {"Authorization": "Bearer demo-operator-a"}
REVIEWER = {"Authorization": "Bearer demo-reviewer-a"}
INPUT_SCHEMA = {"type": "object", "properties": {}}
OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"value": {"type": "string"}},
    "required": ["value"],
}


@pytest.fixture()
def harness(tmp_path: Any) -> Iterator[Any]:
    database = create_engine(f"sqlite:///{tmp_path / 'integration.db'}", connect_args={"check_same_thread": False})
    Base.metadata.create_all(database)
    sessions = sessionmaker(bind=database, class_=Session, expire_on_commit=False)
    executor = LocalEngine(
        session_factory=sessions,
        artifact_root=tmp_path / "artifacts",
        start_reaper=True,
        max_workers=6,
    )
    app = FastAPI()
    app.state.gateway = executor
    app.include_router(router)

    def override_db() -> Iterator[Session]:
        with sessions() as session:
            yield session

    app.dependency_overrides[get_db] = override_db
    with TestClient(app) as client:
        yield type("Harness", (), {"client": client, "sessions": sessions, "engine": executor})()
    executor.close()
    Base.metadata.drop_all(database)
    database.dispose()


def register_agent(harness: Any, agent_id: str, value: str) -> None:
    response = harness.client.post(
        "/v1/agents",
        headers=AUTHOR,
        json={
            "id": agent_id,
            "revision": 1,
            "input_schema": INPUT_SCHEMA,
            "output_schema": OUTPUT_SCHEMA,
            "tool_allowlist": [],
            "resource_limits": {"estimated_cost_usd": 0.01, "max_wall_clock_s": 60},
            "model_policy": {"output": {"value": value}, "latency_s": 0.02},
        },
    )
    assert response.status_code == 201, response.text


def register_workflow(
    harness: Any,
    nodes: list[dict[str, Any]],
    name: str,
    limits: dict[str, Any] | None = None,
) -> dict[str, Any]:
    response = harness.client.post(
        "/v1/workflows",
        headers=AUTHOR,
        json={
            "name": name,
            "nodes": nodes,
            "limits": limits or {"max_cost_usd": 2.5, "max_wall_clock_s": 90000},
        },
    )
    assert response.status_code == 201, response.text
    return response.json()


def launch(harness: Any, workflow: dict[str, Any], key: str, inputs: dict[str, Any] | None = None) -> dict[str, Any]:
    response = harness.client.post(
        "/v1/runs",
        headers={**AUTHOR, "Idempotency-Key": key},
        json={"workflow_id": workflow["id"], "revision": workflow["revision"], "inputs": inputs or {}},
    )
    assert response.status_code == 202, response.text
    return response.json()


def wait_for(harness: Any, run_id: str, *statuses: str, timeout: float = 8) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = harness.client.get(f"/v1/runs/{run_id}", headers=OPERATOR)
        assert response.status_code == 200, response.text
        view = response.json()
        if view["status"] in statuses:
            return view
        time.sleep(0.03)
    raise AssertionError(f"run {run_id} did not reach {statuses}: {view}; scheduler={harness.engine.last_scheduler_error}")


def outbox_count(session: Session, run_id: str) -> int:
    effect_keys = select(Effect.effect_key).where(Effect.run_id == run_id)
    return session.scalar(
        select(func.count(OutboxEntry.id)).where(OutboxEntry.effect_key.in_(effect_keys))
    ) or 0


def test_reference_workflow_approval_and_publication(harness: Any) -> None:
    for agent_id, value in (("researcher", "research"), ("metrics", "metrics"), ("writer", "draft"), ("publisher", "published")):
        register_agent(harness, agent_id, value)
    workflow = register_workflow(
        harness,
        [
            {"id": "research", "agent": "researcher@1"},
            {"id": "metrics", "agent": "metrics@1"},
            {"id": "draft", "agent": "writer@1", "depends_on": ["research", "metrics"]},
            {"id": "review", "type": "approval", "depends_on": ["draft"]},
            {"id": "publish", "agent": "publisher@1", "depends_on": ["review"], "effect": {"destination": "mock-outbox", "operation": "publish", "mode": "dedup"}},
        ],
        "reference",
    )
    accepted = launch(harness, workflow, "reference-run", {"topic": "durable execution"})
    run_id = accepted["run_id"]
    replay = harness.client.post(
        "/v1/runs",
        headers={**AUTHOR, "Idempotency-Key": "reference-run"},
        json={"workflow_id": workflow["id"], "revision": workflow["revision"], "inputs": {"topic": "durable execution"}},
    )
    assert replay.status_code == 202
    assert replay.json()["run_id"] == run_id
    conflict = harness.client.post(
        "/v1/runs",
        headers={**AUTHOR, "Idempotency-Key": "reference-run"},
        json={"workflow_id": workflow["id"], "revision": workflow["revision"], "inputs": {"topic": "changed"}},
    )
    assert conflict.status_code == 409

    waiting = wait_for(harness, run_id, "waiting_for_approval")
    assert set(waiting["completed_nodes"]) == {"research", "metrics", "draft"}
    revision = waiting["artifact_revision"]
    assert revision
    stale = harness.client.post(
        f"/v1/runs/{run_id}/decisions",
        headers=REVIEWER,
        json={"artifact_revision": "art-stale", "decision": "approve"},
    )
    assert stale.status_code == 409
    approved = harness.client.post(
        f"/v1/runs/{run_id}/decisions",
        headers=REVIEWER,
        json={"artifact_revision": revision, "decision": "approve", "idempotency_key": "reference-approval"},
    )
    assert approved.status_code == 202, approved.text
    succeeded = wait_for(harness, run_id, "succeeded")
    assert set(succeeded["completed_nodes"]) == {"research", "metrics", "draft", "review", "publish"}
    assert succeeded["projection"]["projected_event_seq"] == succeeded["projection"]["last_event_seq"]
    assert succeeded["projection"]["lag_ms"] == 0

    with harness.sessions() as session:
        assert outbox_count(session, run_id) == 1
        approvals = list(session.scalars(select(Approval).where(Approval.run_id == run_id, Approval.accepted.is_(True))))
        assert len(approvals) == 1
        decision_events = list(session.scalars(select(Event).where(Event.run_id == run_id, Event.type == "approval.decided")))
        assert len(decision_events) == 1


def test_non_confirmable_effect_recovers_only_after_operator_decision(harness: Any) -> None:
    register_agent(harness, "publisher", "published")
    workflow = register_workflow(
        harness,
        [{"id": "publish", "agent": "publisher@1", "effect": {"destination": "mock-outbox", "operation": "publish", "mode": "non_confirmable", "lose_ack": True}}],
        "ambiguous-publish",
    )
    run_id = launch(harness, workflow, "ambiguous-run")["run_id"]
    waiting = wait_for(harness, run_id, "needs_reconciliation")
    effect_key = waiting["effects"][0]["effect_key"]
    time.sleep(0.15)
    with harness.sessions() as session:
        assert outbox_count(session, run_id) == 1
        assert session.get(Run, run_id).status == "needs_reconciliation"

    resolved = harness.client.post(
        f"/v1/runs/{run_id}/reconcile",
        headers=OPERATOR,
        json={"effect_key": effect_key, "resolution": "confirmed", "evidence": "receipt-operator-1", "idempotency_key": "ambiguous-resolution"},
    )
    assert resolved.status_code == 202, resolved.text
    succeeded = wait_for(harness, run_id, "succeeded")
    assert succeeded["effects"][0]["status"] == "reconciled"
    with harness.sessions() as session:
        assert outbox_count(session, run_id) == 1
        events = list(session.scalars(select(Event).where(Event.run_id == run_id, Event.type == "effect.reconciled")))
        assert len(events) == 1


def test_cancel_replay_with_same_key_returns_current_terminal_state(harness: Any) -> None:
    register_agent(harness, "worker", "done")
    workflow = register_workflow(harness, [{"id": "work", "agent": "worker@1"}], "cancel-replay")
    run_id = launch(harness, workflow, "cancel-run")["run_id"]
    headers = {**OPERATOR, "Idempotency-Key": "cancel-once"}
    first = harness.client.post(f"/v1/runs/{run_id}/cancel", headers=headers)
    second = harness.client.post(f"/v1/runs/{run_id}/cancel", headers=headers)
    assert first.status_code == 202, first.text
    assert second.status_code == 200, second.text
    assert first.json()["status"] == second.json()["status"] == "cancelled"


def test_exact_launch_budget_dispatches_and_settles_once(harness: Any) -> None:
    register_agent(harness, "worker", "done")
    workflow = register_workflow(
        harness,
        [{"id": "work", "agent": "worker@1"}],
        "exact-budget",
        {"max_cost_usd": 0.01, "max_wall_clock_s": 90000},
    )
    run_id = launch(harness, workflow, "exact-budget-run")["run_id"]
    succeeded = wait_for(harness, run_id, "succeeded")
    assert succeeded["cost"]["spent_usd"] == pytest.approx(0.01)
    with harness.sessions() as session:
        ledger = list(session.scalars(select(CostLedger).where(CostLedger.run_id == run_id)))
        assert len(ledger) == 2
        assert sum(float(entry.reserved_usd or 0) for entry in ledger) == pytest.approx(0.01)
        assert sum(float(entry.actual_usd or 0) for entry in ledger) == pytest.approx(0.01)
        assert {entry.attempt_ordinal for entry in ledger} == {1}


def test_concurrent_duplicate_launch_replays_one_run(harness: Any) -> None:
    register_agent(harness, "worker", "done")
    workflow = register_workflow(harness, [{"id": "work", "agent": "worker@1"}], "concurrent-launch")
    payload = {"workflow_id": workflow["id"], "revision": workflow["revision"], "inputs": {"topic": "same"}}
    headers = {**AUTHOR, "Idempotency-Key": "concurrent-launch-key"}

    def submit(_: int) -> Any:
        return harness.client.post("/v1/runs", headers=headers, json=payload)

    with ThreadPoolExecutor(max_workers=6) as pool:
        responses = list(pool.map(submit, range(6)))
    assert [response.status_code for response in responses] == [202] * 6
    run_ids = {response.json()["run_id"] for response in responses}
    assert len(run_ids) == 1
    run_id = run_ids.pop()
    assert wait_for(harness, run_id, "succeeded")["status"] == "succeeded"
    with harness.sessions() as session:
        assert session.scalar(select(func.count(Run.run_id)).where(Run.idempotency_key == "concurrent-launch-key")) == 1
        assert session.scalar(select(func.count(Event.event_id)).where(Event.run_id == run_id, Event.type == "run.created")) == 1


def test_concurrent_duplicate_rerun_replays_one_linked_run(harness: Any) -> None:
    register_agent(harness, "worker", "done")
    workflow = register_workflow(harness, [{"id": "work", "agent": "worker@1"}], "concurrent-rerun")
    original_id = launch(harness, workflow, "original-rerun")["run_id"]
    wait_for(harness, original_id, "succeeded")
    payload = {"inputs": {"topic": "changed"}}
    headers = {**OPERATOR, "Idempotency-Key": "concurrent-rerun-key"}

    def submit(_: int) -> Any:
        return harness.client.post(f"/v1/runs/{original_id}/rerun", headers=headers, json=payload)

    with ThreadPoolExecutor(max_workers=6) as pool:
        responses = list(pool.map(submit, range(6)))
    assert [response.status_code for response in responses] == [202] * 6
    run_ids = {response.json()["run_id"] for response in responses}
    assert len(run_ids) == 1
    rerun_id = run_ids.pop()
    assert rerun_id != original_id
    assert all(response.json()["parent_run_id"] == original_id for response in responses)
    replay = harness.client.post(f"/v1/runs/{original_id}/rerun", headers=headers, json=payload)
    assert replay.status_code == 202
    assert replay.json()["run_id"] == rerun_id
    wait_for(harness, rerun_id, "succeeded")
    with harness.sessions() as session:
        assert session.scalar(select(func.count(Run.run_id)).where(Run.idempotency_key == "concurrent-rerun-key")) == 1
        assert session.scalar(select(func.count(Run.run_id)).where(Run.parent_run_id == original_id)) == 1
