from __future__ import annotations

import copy
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker
from temporalio.exceptions import ApplicationError

from app.activities import MockActivityFailure
from app.contracts import derive_effect_key, hash_value
from app.db import Base
from app.effects import WorkerCrash
from app.models import Approval, CostLedger, Effect, Event, NodeAttempt, OutboxEntry, Run
from app.temporal import (
    agent_resource_for_node,
    approval_revision,
    budget_error,
    build_input_manifest,
    decision_error,
    ready_nodes,
    required_failure,
    resource_for_node,
    resource_task_queues,
    retry_policy_for_node,
)
import app.worker as worker_module
from app.worker import TemporalActivities


OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"value": {"type": "string"}},
    "required": ["value"],
    "additionalProperties": False,
}


def activity_node(
    node_id: str,
    *,
    depends_on: list[str] | None = None,
    optional_depends_on: list[str] | None = None,
    policy: dict | None = None,
    effect: dict | None = None,
    tools: list[str] | None = None,
) -> dict:
    resolved = {
        "id": node_id,
        "revision": 1,
        "input_schema": {"type": "object", "properties": {}},
        "output_schema": OUTPUT_SCHEMA,
        "tool_allowlist": tools or [],
        "resource_limits": {
            "estimated_cost_usd": 0.01,
            "max_wall_clock_s": 60,
            "model": "mock-pinned",
            "tokens_in": 10,
            "tokens_out": 5,
        },
        "model_policy": {"output": {"value": node_id}, **(policy or {})},
    }
    return {
        "id": node_id,
        "agent": f"{node_id}@1",
        "type": "activity",
        "tools": tools or [],
        "depends_on": depends_on or [],
        "optional_depends_on": optional_depends_on or [],
        "effect": effect,
        "resolved_agent": resolved,
    }


def approval_node(node_id: str = "review", *, depends_on: list[str] | None = None) -> dict:
    return {
        "id": node_id,
        "agent": None,
        "type": "approval",
        "tools": [],
        "depends_on": depends_on or [],
        "optional_depends_on": [],
        "effect": None,
        "resolved_agent": None,
    }


def effect_spec(mode: str, **faults: bool) -> dict:
    return {
        "destination": "mock-outbox",
        "operation": "publish",
        "mode": mode,
        "lose_ack": faults.get("lose_ack", False),
        "crash_after_accept": faults.get("crash_after_accept", False),
    }


@pytest.fixture
def harness(tmp_path):
    database = create_engine(
        f"sqlite:///{tmp_path / 'temporal-activities.db'}",
        connect_args={"check_same_thread": False},
        pool_pre_ping=True,
    )
    Base.metadata.create_all(database)
    factory = sessionmaker(bind=database, expire_on_commit=False)
    activities = TemporalActivities(factory, artifact_root=tmp_path / "artifacts")
    try:
        yield factory, activities
    finally:
        database.dispose()


def create_run(factory, nodes: list[dict], *, tenant_id: str = "tenant-a") -> str:
    run_id = f"run_{uuid.uuid4().hex}"
    agents = {
        node["agent"]: copy.deepcopy(node["resolved_agent"])
        for node in nodes
        if node.get("type") != "approval"
    }
    with factory() as session:
        run = Run(
            run_id=run_id,
            engine_id=run_id,
            tenant_id=tenant_id,
            workflow_id="wf-test",
            workflow_revision=1,
            status="queued",
            inputs={"topic": "durable execution"},
            pinned={"agents": agents, "policies": {"approval_ttl_seconds": 60}},
            graph={
                "name": "test",
                "nodes": copy.deepcopy(nodes),
                "limits": {"max_cost_usd": 5.0, "max_wall_clock_s": 90000},
            },
            started_by="author-a",
            cost_reserved=5.0,
            last_event_seq=1,
            projection_seq=1,
        )
        session.add(run)
        session.add(
            Event(
                event_id=f"evt_created_{run_id}",
                run_id=run_id,
                tenant_id=tenant_id,
                seq=1,
                schema_version=1,
                type="run.created",
                trace_id=f"trace_{hash_value([tenant_id, run_id])[:24]}",
                payload={"run_status": "queued"},
            )
        )
        for node in nodes:
            if node.get("effect"):
                spec = node["effect"]
                session.add(
                    Effect(
                        tenant_id=tenant_id,
                        effect_key=derive_effect_key(tenant_id, run_id, node["id"], spec["operation"]),
                        run_id=run_id,
                        node_id=node["id"],
                        destination=spec["destination"],
                        operation=spec["operation"],
                        status="intended",
                    )
                )
        session.commit()
    return run_id


def identity(run_id: str, tenant_id: str = "tenant-a") -> dict:
    return {"run_id": run_id, "tenant_id": tenant_id}


def agent_payload(factory, activities: TemporalActivities, run_id: str, node_id: str) -> dict:
    with factory() as session:
        run = session.get(Run, run_id)
        node = next(node for node in run.graph["nodes"] if node["id"] == node_id)
        return {
            **identity(run_id, run.tenant_id),
            "node_id": node_id,
            "node": copy.deepcopy(node),
            "input_manifest": copy.deepcopy(run.inputs),
            "missing_optional": [],
            "resource": agent_resource_for_node(node),
        }


def execute_agent(activities: TemporalActivities, payload: dict, attempt: int = 1) -> dict:
    return activities.execute_agent(
        payload,
        _info=SimpleNamespace(
            activity_id=f"test-{payload['run_id']}-{payload['node_id']}",
            attempt=attempt,
        ),
    )


def effect_payload(payload: dict, agent_result: dict) -> dict:
    return {
        **payload,
        "agent_result": agent_result,
        "artifact_revision": agent_result["output_hash"],
    }


def outbox_count(factory, run_id: str) -> int:
    with factory() as session:
        run = session.get(Run, run_id)
        effect_keys = list(
            session.scalars(
                select(Effect.effect_key).where(
                    Effect.tenant_id == run.tenant_id,
                    Effect.run_id == run.run_id,
                )
            )
        )
        if not effect_keys:
            return 0
        return int(
            session.scalar(
                select(func.count(OutboxEntry.id)).where(
                    OutboxEntry.tenant_id == run.tenant_id,
                    OutboxEntry.effect_key.in_(effect_keys),
                )
            )
            or 0
        )


def test_ready_join_optional_marker_and_reference_only_manifest():
    research = activity_node("research")
    metrics = activity_node("metrics")
    join = activity_node(
        "join", depends_on=["research"], optional_depends_on=["metrics"]
    )
    graph = {"nodes": [join, metrics, research]}
    assert [node["id"] for node in ready_nodes(graph, {})] == ["metrics", "research"]

    results = {
        "research": {
            "status": "succeeded",
            "output_ref": "artifact:///research.json",
            "output_hash": "hash-research",
            "output": {"large": "must not be copied"},
        },
        "metrics": {"status": "failed", "error_class": "mock_failure"},
    }
    assert [node["id"] for node in ready_nodes(graph, results)] == ["join"]
    manifest = build_input_manifest({"topic": "durable"}, join, results)
    assert manifest["research"] == {
        "output_ref": "artifact:///research.json",
        "output_hash": "hash-research",
    }
    assert manifest["metrics"] == {"missing_optional": True}
    assert "output" not in manifest["research"]
    assert required_failure(graph["nodes"], "metrics") is False
    assert required_failure(graph["nodes"], "research") is True


def test_resource_queues_retries_budget_and_exact_revision_signal_validation():
    model = activity_node("model")
    tool = activity_node("tool", tools=["mcp:search"])
    publish = activity_node("publish", effect=effect_spec("dedup"))
    ambiguous = activity_node("ambiguous", effect=effect_spec("non_confirmable"))
    assert resource_for_node(model) == "model"
    assert resource_for_node(tool) == "tool"
    assert resource_for_node(publish) == "publish"
    assert agent_resource_for_node(publish) == "model"
    assert agent_resource_for_node(tool) == "tool"
    assert resource_task_queues("execution") == {
        "model": "execution:model",
        "tool": "execution:tool",
        "publish": "execution:publish",
    }
    assert retry_policy_for_node(publish).maximum_attempts == 3
    assert retry_policy_for_node(ambiguous).maximum_attempts == 3
    assert retry_policy_for_node(ambiguous, for_effect=True).maximum_attempts == 1
    assert retry_policy_for_node(publish, for_effect=True).maximum_attempts == 3
    assert retry_policy_for_node(publish).backoff_coefficient == 2.0

    graph = {"limits": {"max_cost_usd": 0.05, "max_wall_clock_s": 100}}
    assert budget_error(graph, model, committed_usd=0.049, elapsed_seconds=0)["code"] == "cost_exceeded"
    assert budget_error(graph, model, committed_usd=0, elapsed_seconds=99)["code"] == "wall_clock_exceeded"
    assert budget_error(graph, model, committed_usd=0, elapsed_seconds=0) is None

    now = datetime.now(timezone.utc)
    expires = now + timedelta(minutes=1)
    exact = {"artifact_revision": "rev-1", "decision": "approve"}
    assert decision_error(exact, artifact_revision="rev-1", now=now, expires_at=expires) is None
    assert decision_error(
        {**exact, "artifact_revision": "old"},
        artifact_revision="rev-1",
        now=now,
        expires_at=expires,
    )["code"] == "stale_artifact_revision"
    assert decision_error(
        exact, artifact_revision="rev-1", now=expires, expires_at=expires
    )["code"] == "approval_expired"

    review = approval_node(depends_on=["model"])
    manifest = build_input_manifest(
        {}, review, {"model": {"status": "succeeded", "output_ref": "artifact:///model", "output_hash": "hash-model"}}
    )
    assert approval_revision(review, manifest) == "hash-model"


def test_agent_activity_persists_tenant_attempt_cost_events_and_is_idempotent(harness):
    factory, activities = harness
    run_id = create_run(factory, [activity_node("work", policy={"actual_cost_usd": 0.02})])
    payload = agent_payload(factory, activities, run_id, "work")
    assert activities.start_execution(identity(run_id))["status"] == "running"

    first = execute_agent(activities, payload)
    second = execute_agent(activities, payload, attempt=2)
    assert second == first
    assert first["status"] == "succeeded"
    assert first["output_ref"].startswith("artifact:///")
    assert len(first["output_hash"]) == 64
    assert first["node_reserved_usd"] == pytest.approx(0.01)
    assert "output" not in first

    with factory() as session:
        attempts = list(session.scalars(select(NodeAttempt).where(NodeAttempt.run_id == run_id)))
        assert len(attempts) == 1
        attempt = attempts[0]
        assert attempt.tenant_id == "tenant-a"
        assert attempt.status == "succeeded"
        assert attempt.output is None
        assert attempt.output_ref == first["output_ref"]
        ledger_rows = list(
            session.scalars(
                select(CostLedger)
                .where(
                    CostLedger.run_id == run_id,
                    CostLedger.node_id == "work",
                    CostLedger.attempt_ordinal == 1,
                )
                .order_by(CostLedger.id)
            )
        )
        assert len(ledger_rows) == 2
        reservation, settlement = ledger_rows
        assert reservation.tenant_id == "tenant-a"
        assert reservation.reserved_usd == pytest.approx(0.01)
        assert reservation.actual_usd == 0
        assert settlement.reserved_usd == 0
        assert settlement.actual_usd == pytest.approx(0.02)
        assert settlement.id != reservation.id
        events = list(session.scalars(select(Event).where(Event.run_id == run_id).order_by(Event.seq)))
        assert [event.seq for event in events] == list(range(1, len(events) + 1))
        assert {event.tenant_id for event in events} == {"tenant-a"}
        assert len({event.trace_id for event in events}) == 1
        assert activities.artifacts.read(attempt.input_ref)["topic"] == "durable execution"
        assert activities.artifacts.read(attempt.output_ref) == {"value": "work"}

    assert activities.finish_execution({**identity(run_id), "status": "succeeded"})["status"] == "succeeded"
    with factory() as session:
        run = session.get(Run, run_id)
        assert run.status == "succeeded"
        assert run.finished_at is not None
        assert run.cost_spent == pytest.approx(0.02)


def test_retry_appends_attempt_reservations_and_a_separate_settlement(harness):
    factory, activities = harness
    run_id = create_run(factory, [activity_node("work", policy={"fail": "first attempt"})])
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "work")
    with pytest.raises(MockActivityFailure):
        execute_agent(activities, payload)

    # The activity reads the server-side pinned graph, not the payload's node.
    with factory() as session:
        run = session.get(Run, run_id)
        graph = copy.deepcopy(run.graph)
        graph["nodes"][0]["resolved_agent"]["model_policy"]["fail"] = False
        run.graph = graph
        session.commit()

    result = execute_agent(activities, payload, attempt=2)
    assert result["ordinal"] == 2
    assert result["node_reserved_usd"] == pytest.approx(0.02)
    with factory() as session:
        attempts = list(
            session.scalars(
                select(NodeAttempt)
                .where(NodeAttempt.run_id == run_id)
                .order_by(NodeAttempt.ordinal)
            )
        )
        assert [attempt.ordinal for attempt in attempts] == [1, 2]
        assert [attempt.status for attempt in attempts] == ["failed", "succeeded"]
        assert attempts[0].lease_id != attempts[1].lease_id
        rows = list(
            session.scalars(
                select(CostLedger)
                .where(CostLedger.run_id == run_id, CostLedger.node_id == "work")
                .order_by(CostLedger.id)
            )
        )
        assert len(rows) == 3
        assert [(row.attempt_ordinal, row.reserved_usd, row.actual_usd) for row in rows] == [
            (1, pytest.approx(0.01), 0),
            (2, pytest.approx(0.01), 0),
            (2, 0, pytest.approx(0.01)),
        ]
        assert session.get(Run, run_id).cost_spent == pytest.approx(0.01)


def test_approval_activity_rechecks_revision_and_persists_accepted_decision(harness):
    factory, activities = harness
    run_id = create_run(factory, [approval_node()])
    activities.start_execution(identity(run_id))
    expires = datetime.now(timezone.utc) + timedelta(minutes=5)
    begun = activities.begin_approval(
        {
            **identity(run_id),
            "node_id": "review",
            "input_manifest": {"topic": "durable execution"},
            "missing_optional": [],
            "artifact_revision": "rev-exact",
            "expires_at": expires.isoformat(),
        }
    )
    decision = {
        **identity(run_id),
        **begun,
        "node_id": "review",
        "decision": "approve",
        "actor": "reviewer-a",
    }
    with pytest.raises(ApplicationError) as stale:
        activities.record_decision({**decision, "artifact_revision": "rev-stale"})
    assert stale.value.type == "stale_artifact_revision"

    decided = activities.record_decision(decision)
    assert decided["run_status"] == "running"
    with factory() as session:
        approval = session.scalar(select(Approval).where(Approval.run_id == run_id))
        assert approval.tenant_id == "tenant-a"
        assert approval.accepted is True
        assert approval.role == "reviewer"
        assert approval.artifact_revision == "rev-exact"
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert attempt.status == "succeeded"
        assert attempt.output_ref == decided["output_ref"]
        run = session.get(Run, run_id)
        assert run.status == "running"
        assert run.approval_expires_at is None
        assert session.scalar(select(func.count(Approval.id)).where(Approval.run_id == run_id)) == 1


@pytest.mark.parametrize("mode", ["dedup", "queryable"])
def test_confirmable_lost_ack_recovers_prior_receipt_without_duplicate_write(harness, mode):
    factory, activities = harness
    run_id = create_run(
        factory,
        [activity_node("publish", effect=effect_spec(mode, lose_ack=True))],
    )
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "publish")
    agent = execute_agent(activities, payload)
    assert agent["status"] == "succeeded"
    effect_payload_value = effect_payload(payload, agent)

    confirmed = activities.execute_effect(effect_payload_value)
    assert confirmed["status"] == "succeeded"
    assert confirmed["effect_status"] == "confirmed"
    assert activities.execute_effect(effect_payload_value)["receipt_ref"] == confirmed["receipt_ref"]
    assert outbox_count(factory, run_id) == 1
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        assert effect.tenant_id == "tenant-a"
        assert effect.receipt_ref == confirmed["receipt_ref"]
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert attempt.status == "succeeded"
        event = session.scalar(select(Event).where(Event.run_id == run_id, Event.type == "effect.confirmed"))
        assert event.payload["deduplicated"] is True


def test_dedup_post_accept_crash_recovers_on_retry_with_one_write(harness):
    factory, activities = harness
    run_id = create_run(
        factory,
        [activity_node("publish", effect=effect_spec("dedup", crash_after_accept=True))],
    )
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "publish")
    agent = execute_agent(activities, payload)
    body = effect_payload(payload, agent)
    with pytest.raises(WorkerCrash):
        activities.execute_effect(body)
    assert outbox_count(factory, run_id) == 1

    recovered = activities.execute_effect(body)
    assert recovered["status"] == "succeeded"
    assert recovered["effect_status"] == "confirmed"
    assert outbox_count(factory, run_id) == 1


def test_non_confirmable_lost_ack_never_retries_and_operator_resumes(harness):
    factory, activities = harness
    run_id = create_run(
        factory,
        [activity_node("publish", effect=effect_spec("non_confirmable", lose_ack=True))],
    )
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "publish")
    agent = execute_agent(activities, payload)
    effect_payload_value = effect_payload(payload, agent)

    uncertain = activities.execute_effect(effect_payload_value)
    assert uncertain["status"] == "needs_reconciliation"
    assert activities.execute_effect(effect_payload_value)["status"] == "needs_reconciliation"
    assert outbox_count(factory, run_id) == 1
    with factory() as session:
        assert session.get(Run, run_id).status == "needs_reconciliation"
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        assert effect.status == "uncertain"

    resolved = activities.resolve_effect(
        {
            **effect_payload_value,
            "effect_key": uncertain["effect_key"],
            "resolution": "confirmed",
            "evidence": "operator-receipt-1",
            "reason": None,
            "terminal_status": None,
        }
    )
    assert resolved["run_status"] == "running"
    assert resolved["effect_status"] == "reconciled"
    assert outbox_count(factory, run_id) == 1
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        assert effect.receipt_ref == "operator-receipt-1"
        assert effect.evidence == "operator-receipt-1"
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert attempt.status == "succeeded"
        assert session.get(Run, run_id).status == "running"


def test_cancel_waits_for_uncertain_effect_then_preserves_terminal_cancel(harness):
    factory, activities = harness
    run_id = create_run(
        factory,
        [activity_node("publish", effect=effect_spec("non_confirmable", lose_ack=True))],
    )
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "publish")
    agent = execute_agent(activities, payload)
    body = effect_payload(payload, agent)
    uncertain = activities.execute_effect(body)

    assert activities.cancel_execution(identity(run_id))["status"] == "needs_reconciliation"
    resolved = activities.resolve_effect(
        {
            **body,
            "effect_key": uncertain["effect_key"],
            "resolution": "confirmed",
            "evidence": "operator-receipt-cancel",
            "reason": None,
            "terminal_status": "cancelled",
        }
    )
    assert resolved["run_status"] == "cancelled"
    with factory() as session:
        run = session.get(Run, run_id)
        assert run.cancel_requested is True
        assert run.status == "cancelled"
        assert run.finished_at is not None
        assert session.scalar(select(Effect).where(Effect.run_id == run_id)).status == "reconciled"
    assert outbox_count(factory, run_id) == 1


@pytest.mark.asyncio
async def test_worker_constructs_sized_activity_executors_and_shuts_them_down(monkeypatch, tmp_path):
    monkeypatch.setattr(
        worker_module,
        "settings",
        SimpleNamespace(
            temporal_host="localhost:7233",
            temporal_namespace="default",
            temporal_task_queue="worker-test",
            artifact_root=tmp_path,
            tenant_model_concurrency=4,
            global_model_concurrency=6,
        ),
    )

    async def fake_connect(*args, **kwargs):
        return object()

    created = []

    class FakeWorker:
        def __init__(self, client, **kwargs):
            self.kwargs = kwargs
            created.append(self)

        async def run(self):
            return None

        async def shutdown(self):
            return None

    monkeypatch.setattr(worker_module.Client, "connect", fake_connect)
    monkeypatch.setattr(worker_module, "Worker", FakeWorker)

    await worker_module._run_worker()

    assert len(created) == 4
    assert {worker.kwargs["task_queue"] for worker in created} == {
        "worker-test",
        "worker-test:model",
        "worker-test:tool",
        "worker-test:publish",
    }
    for worker in created:
        executor = worker.kwargs["activity_executor"]
        assert isinstance(executor, ThreadPoolExecutor)
        assert executor._max_workers == worker.kwargs["max_concurrent_activities"]
        with pytest.raises(RuntimeError, match="shutdown"):
            executor.submit(lambda: None)
