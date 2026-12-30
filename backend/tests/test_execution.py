from __future__ import annotations

import time
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

import app.execution as execution_module
from app.contracts import derive_effect_key
from app.db import Base
from app.execution import ExecutionError, LocalEngine
from app.models import Approval, CostLedger, Effect, Event, NodeAttempt, OutboxEntry, Run
from app.projection import build_run_view, rebuild_projection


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
    allowlist: list[str] | None = None,
) -> dict:
    resolved = {
        "id": node_id,
        "revision": 1,
        "input_schema": {"type": "object", "properties": {}},
        "output_schema": OUTPUT_SCHEMA,
        "tool_allowlist": allowlist or [],
        "resource_limits": {
            "estimated_cost_usd": 0.01,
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


def effect_spec(mode: str = "dedup", **faults: bool) -> dict:
    return {
        "destination": "mock-outbox",
        "operation": "publish",
        "mode": mode,
        "lose_ack": faults.get("lose_ack", False),
        "crash_after_accept": faults.get("crash_after_accept", False),
    }


def create_run(
    factory,
    nodes: list[dict],
    *,
    run_id: str | None = None,
    tenant_id: str = "tenant-a",
) -> str:
    run_id = run_id or f"run_{uuid.uuid4().hex}"
    agents = {
        node["agent"]: node["resolved_agent"]
        for node in nodes
        if node.get("type") != "approval"
    }
    with factory() as session:
        session.add(
            Run(
                run_id=run_id,
                engine_id=f"local-{run_id}",
                tenant_id=tenant_id,
                workflow_id="wf-test",
                workflow_revision=1,
                status="queued",
                inputs={"topic": "durable execution"},
                pinned={"agents": agents, "policies": {"approval_ttl_seconds": 60}},
                graph={"name": "test", "nodes": nodes, "limits": {"max_cost_usd": 5.0}},
                started_by="author-a",
                cost_reserved=5.0,
            )
        )
        session.commit()
    return run_id


def start(
    factory, engine: LocalEngine, nodes: list[dict], *, tenant_id: str = "tenant-a"
) -> str:
    run_id = create_run(factory, nodes, tenant_id=tenant_id)
    engine.start_run(run_id)
    return run_id


def wait_status(factory, engine: LocalEngine, run_id: str, *statuses: str, timeout: float = 4) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with factory() as session:
            status = session.scalar(select(Run.status).where(Run.run_id == run_id))
        if status in statuses:
            return str(status)
        time.sleep(0.01)
    raise AssertionError(
        f"run {run_id} did not reach {statuses}; last status={status!r}, "
        f"scheduler error={engine.last_scheduler_error!r}"
    )


def wait_effect(factory, engine: LocalEngine, run_id: str, status: str, timeout: float = 4) -> Effect:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with factory() as session:
            effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
            if effect and effect.status == status:
                session.expunge(effect)
                return effect
        time.sleep(0.01)
    raise AssertionError(f"effect did not reach {status}: {engine.last_scheduler_error!r}")


def outbox_count(factory, run_id: str) -> int:
    with factory() as session:
        run = session.scalar(select(Run).where(Run.run_id == run_id))
        return session.scalar(
            select(func.count(OutboxEntry.id)).where(
                OutboxEntry.tenant_id == run.tenant_id,
                OutboxEntry.effect_key == derive_effect_key(
                    run.tenant_id, run_id, "publish", "publish"
                ),
            )
        )


@pytest.fixture
def harness(tmp_path):
    database = create_engine(
        f"sqlite:///{tmp_path / 'execution.db'}",
        connect_args={"check_same_thread": False},
        pool_pre_ping=True,
    )
    Base.metadata.create_all(database)
    factory = sessionmaker(bind=database, expire_on_commit=False)
    engine = LocalEngine(
        session_factory=factory,
        artifact_root=tmp_path / "artifacts",
        start_reaper=False,
        max_workers=6,
    )
    try:
        yield factory, engine
    finally:
        engine.close()
        database.dispose()


def test_parallel_dag_join_events_cost_and_projection(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node("research", policy={"latency_s": 0.3}),
            activity_node("metrics", policy={"latency_s": 0.3}),
            activity_node("draft", depends_on=["research", "metrics"]),
        ],
    )

    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    with factory() as session:
        attempts = list(session.scalars(select(NodeAttempt).where(NodeAttempt.run_id == run_id)))
        by_node = {attempt.node_id: attempt for attempt in attempts}
        assert by_node["research"].started_at < by_node["metrics"].finished_at
        assert by_node["metrics"].started_at < by_node["research"].finished_at
        assert by_node["draft"].started_at >= max(
            by_node["research"].finished_at, by_node["metrics"].finished_at
        )
        assert by_node["draft"].input_manifest["research"]["output_hash"]
        ledger = list(session.scalars(select(CostLedger).where(CostLedger.run_id == run_id)))
        assert len(ledger) == 6  # one append-only reservation and settlement per node
        assert sum(float(entry.reserved_usd or 0) for entry in ledger) == pytest.approx(0.03)
        assert sum(float(entry.actual_usd or 0) for entry in ledger) == pytest.approx(0.03)
        events = list(
            session.scalars(select(Event).where(Event.run_id == run_id).order_by(Event.seq))
        )
        assert [event.seq for event in events] == list(range(1, len(events) + 1))
        assert {event.schema_version for event in events} == {1}
        assert len({event.trace_id for event in events}) == 1
        assert all(event.tenant_id == "tenant-a" for event in events)
        view = build_run_view(session, run_id, "tenant-a")
        assert view["completed_nodes"] == ["research", "metrics", "draft"]
        assert view["cost"]["spent_usd"] == pytest.approx(0.03)
        assert view["projection"]["last_event_seq"] == len(events)
        assert view["projection"]["projected_event_seq"] == len(events)
        assert view["projection"]["lag_ms"] == 0
        assert build_run_view(session, run_id, "tenant-b") is None

        run = session.scalar(select(Run).where(Run.run_id == run_id))
        run.status = "failed"
        run.cost_reserved = 0
        run.projection_seq = 0
        session.commit()
        rebuilt = rebuild_projection(session, run_id)
        assert rebuilt["status"] == "succeeded"
        assert rebuilt["completed_nodes"] == view["completed_nodes"]
        assert rebuilt["cost"]["reserved_usd"] == view["cost"]["reserved_usd"]
        assert rebuilt["projection"]["projected_event_seq"] == len(events)
        assert rebuilt["projection"]["lag_ms"] == 0


def test_optional_failure_is_explicit_missing_optional(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node("required"),
            activity_node("optional", policy={"fail": True}),
            activity_node(
                "join", depends_on=["required"], optional_depends_on=["optional"]
            ),
        ],
    )

    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    with factory() as session:
        join = session.scalar(
            select(NodeAttempt).where(NodeAttempt.run_id == run_id, NodeAttempt.node_id == "join")
        )
        assert join.input_manifest["optional"] == {"missing_optional": True}
        event = session.scalar(
            select(Event).where(
                Event.run_id == run_id,
                Event.type == "node.dispatched",
                Event.payload["node_id"].as_string() == "join",
            )
        )
        assert event.payload["missing_optional"] == ["optional"]
        assert event.payload["input_manifest"]["optional"]["missing_optional"] is True


def test_approval_rejects_stale_revision_then_exact_decision_resumes(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node("draft"),
            approval_node(depends_on=["draft"]),
            activity_node("publish", depends_on=["review"], effect=effect_spec()),
        ],
    )
    wait_status(factory, engine, run_id, "waiting_for_approval")
    with factory() as session:
        run = session.scalar(select(Run).where(Run.run_id == run_id))
        revision = run.artifact_revision
        running = session.scalar(
            select(func.count(NodeAttempt.ordinal)).where(
                NodeAttempt.run_id == run_id, NodeAttempt.status == "running"
            )
        )
        assert running == 0

    with pytest.raises(ExecutionError) as stale:
        engine.decide(run_id, "stale-revision", "approve", "reviewer-a")
    assert stale.value.status_code == 409
    assert stale.value.code == "stale_artifact_revision"
    assert wait_status(factory, engine, run_id, "waiting_for_approval") == "waiting_for_approval"

    engine.decide(run_id, revision, "approve", "reviewer-a")
    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    with factory() as session:
        approval = session.scalar(select(Approval).where(Approval.run_id == run_id))
        assert approval.accepted is True
        assert approval.tenant_id == "tenant-a"
        assert approval.artifact_revision == revision
        outbox = session.scalar(select(OutboxEntry).where(OutboxEntry.tenant_id == "tenant-a"))
        assert outbox.artifact_revision == revision


def test_approval_expiry_is_terminal_and_blocks_publish(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node("draft"),
            approval_node(depends_on=["draft"]),
            activity_node("publish", depends_on=["review"], effect=effect_spec()),
        ],
    )
    wait_status(factory, engine, run_id, "waiting_for_approval")
    with factory() as session:
        run = session.scalar(select(Run).where(Run.run_id == run_id))
        run.approval_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        session.commit()

    assert engine.expire_due() == 1
    assert engine.wait_for_terminal(run_id, 2) == "expired"
    with factory() as session:
        assert session.scalar(select(func.count(OutboxEntry.id))) == 0
        assert session.scalar(
            select(func.count(NodeAttempt.ordinal)).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "publish"
            )
        ) == 0
        review = session.scalar(
            select(NodeAttempt).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "review"
            )
        )
        assert review.status == "expired"


def test_cancel_is_idempotent_and_lists_completed_effect_compensation(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node("publish", effect=effect_spec()),
            activity_node("slow", policy={"latency_s": 10}),
            activity_node("never", depends_on=["slow"]),
        ],
    )
    wait_effect(factory, engine, run_id, "confirmed")
    with factory() as session:
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            slow = session.scalar(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == run_id, NodeAttempt.node_id == "slow"
                )
            )
            if slow:
                break
            time.sleep(0.01)
        assert slow is not None

    engine.cancel(run_id)
    assert engine.wait_for_terminal(run_id, 2) == "cancelled"
    with factory() as session:
        run = session.scalar(select(Run).where(Run.run_id == run_id))
        first_seq, first_finished = run.last_event_seq, run.finished_at
        view = build_run_view(session, run_id, "tenant-a")
        assert len(view["compensation_required"]) == 1
        assert view["compensation_required"][0]["node_id"] == "publish"
        assert session.scalar(
            select(func.count(NodeAttempt.ordinal)).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "never"
            )
        ) == 0

    engine.cancel(run_id)
    with factory() as session:
        run = session.scalar(select(Run).where(Run.run_id == run_id))
        assert run.last_event_seq == first_seq
        assert run.finished_at == first_finished


def test_dedup_lost_ack_returns_prior_receipt_with_one_row(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [activity_node("publish", effect=effect_spec("dedup", lose_ack=True))],
    )

    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    assert outbox_count(factory, run_id) == 1
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        assert effect.status == "confirmed"
        assert effect.receipt_ref.startswith("receipt_")
        event = session.scalar(
            select(Event).where(Event.run_id == run_id, Event.type == "effect.confirmed")
        )
        assert event.payload["deduplicated"] is True


def test_queryable_lost_ack_looks_up_prior_receipt(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [activity_node("publish", effect=effect_spec("queryable", lose_ack=True))],
    )

    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    assert outbox_count(factory, run_id) == 1
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        assert effect.status == "confirmed"
        assert engine.outbox.lookup("tenant-a", effect.effect_key, mode="queryable")[
            "receipt_ref"
        ] == effect.receipt_ref


def test_non_confirmable_lost_ack_never_retries_and_operator_resumes(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [activity_node("publish", effect=effect_spec("non_confirmable", lose_ack=True))],
    )
    wait_status(factory, engine, run_id, "needs_reconciliation")
    engine.recover()
    time.sleep(0.15)
    assert outbox_count(factory, run_id) == 1

    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        assert effect.status == "uncertain"
        key = effect.effect_key
    engine.reconcile(run_id, key, "confirmed", evidence="operator-receipt-1")
    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    assert outbox_count(factory, run_id) == 1
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        assert effect.status == "reconciled"
        assert effect.receipt_ref == "operator-receipt-1"


def test_crash_recovery_dedups_and_does_not_recompute_upstream(harness):
    factory, engine = harness
    run_id = create_run(
        factory,
        [
            activity_node("research"),
            activity_node(
                "publish",
                depends_on=["research"],
                effect=effect_spec("dedup", crash_after_accept=True),
            ),
        ],
    )
    with factory() as session:
        run = session.scalar(select(Run).where(Run.run_id == run_id))
        run.cost_reserved = 0.02
        graph = dict(run.graph)
        graph["limits"] = {"max_cost_usd": 0.02, "max_wall_clock_s": 90000}
        run.graph = graph
        session.commit()
    engine.start_run(run_id)
    wait_effect(factory, engine, run_id, "intended")
    deadline = time.monotonic() + 2
    while outbox_count(factory, run_id) != 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert outbox_count(factory, run_id) == 1

    engine.recover()
    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    assert outbox_count(factory, run_id) == 1
    with factory() as session:
        research_attempts = list(
            session.scalars(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == run_id, NodeAttempt.node_id == "research"
                )
            )
        )
        publish_attempts = list(
            session.scalars(
                select(NodeAttempt)
                .where(NodeAttempt.run_id == run_id, NodeAttempt.node_id == "publish")
                .order_by(NodeAttempt.ordinal)
            )
        )
        assert len(research_attempts) == 1
        assert [attempt.ordinal for attempt in publish_attempts] == [1, 2]
        assert publish_attempts[0].status == "interrupted"
        assert publish_attempts[1].status == "succeeded"
        assert publish_attempts[0].lease_id != publish_attempts[1].lease_id
        assert publish_attempts[0].output_hash == publish_attempts[1].output_hash


def test_non_confirmable_crash_recovers_to_reconciliation_then_abandons(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node(
                "publish",
                effect=effect_spec("non_confirmable", crash_after_accept=True),
            )
        ],
    )
    wait_effect(factory, engine, run_id, "intended")
    deadline = time.monotonic() + 2
    while outbox_count(factory, run_id) != 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    engine.recover()
    wait_status(factory, engine, run_id, "needs_reconciliation")
    time.sleep(0.15)
    assert outbox_count(factory, run_id) == 1

    with factory() as session:
        key = session.scalar(select(Effect.effect_key).where(Effect.run_id == run_id))
    engine.reconcile(run_id, key, "abandoned", reason="operator abandoned duplicate risk")
    assert engine.wait_for_terminal(run_id, 2) == "abandoned"
    assert outbox_count(factory, run_id) == 1


def test_stale_lease_completion_is_rejected_and_audited(harness):
    factory, engine = harness
    run_id = create_run(factory, [activity_node("work")])
    with factory() as session:
        run = session.scalar(select(Run).where(Run.run_id == run_id))
        run.status = "running"
        session.add_all(
            [
                NodeAttempt(
                    run_id=run_id,
                    tenant_id="tenant-a",
                    node_id="work",
                    ordinal=1,
                    lease_id="old-lease",
                    status="running",
                    input_manifest={},
                ),
                NodeAttempt(
                    run_id=run_id,
                    tenant_id="tenant-a",
                    node_id="work",
                    ordinal=2,
                    lease_id="new-lease",
                    status="running",
                    input_manifest={},
                ),
            ]
        )
        session.commit()

    assert not engine.complete_attempt(run_id, "work", 1, "old-lease", {"value": "old"})
    assert engine.complete_attempt(run_id, "work", 2, "new-lease", {"value": "new"})
    assert engine.wait_for_terminal(run_id, 2) == "succeeded"
    with factory() as session:
        old = session.scalar(
            select(NodeAttempt).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "work", NodeAttempt.ordinal == 1
            )
        )
        assert old.output is None
        assert old.output_ref is None
        stale = session.scalar(
            select(Event).where(
                Event.run_id == run_id, Event.type == "attempt.stale_completion"
            )
        )
        assert stale.payload["lease_id"] == "old-lease"
        assert stale.tenant_id == "tenant-a"


@pytest.mark.parametrize(
    ("policy", "tools", "expected_error"),
    [
        ({"requested_tools": ["mcp:undeclared"]}, [], "tool_not_allowed"),
        ({"output": {"unexpected": "value"}}, [], "output_schema_invalid"),
    ],
)
def test_activity_enforces_tools_and_output_schema(harness, policy, tools, expected_error):
    factory, engine = harness
    run_id = start(factory, engine, [activity_node("work", policy=policy, tools=tools)])

    assert engine.wait_for_terminal(run_id, 3) == "failed"
    with factory() as session:
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert attempt.error_class == expected_error
        event = session.scalar(
            select(Event).where(Event.run_id == run_id, Event.type == "attempt.failed")
        )
        assert event.payload["error_class"] == expected_error


def test_cost_budget_fails_before_model_call(harness):
    factory, engine = harness
    run_id = create_run(factory, [activity_node("expensive")])
    with factory() as session:
        run = session.scalar(select(Run).where(Run.run_id == run_id))
        run.cost_reserved = 0.001
        graph = dict(run.graph)
        graph["limits"] = {"max_cost_usd": 0.001, "max_wall_clock_s": 90000}
        run.graph = graph
        session.commit()
    engine.start_run(run_id)

    assert engine.wait_for_terminal(run_id, 3) == "failed"
    with factory() as session:
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert attempt.error_class == "budget_exceeded"
        assert attempt.output_ref is None
        event = session.scalar(
            select(Event).where(Event.run_id == run_id, Event.type == "attempt.failed")
        )
        assert event.payload["reason"] == "cost_exceeded"
        assert session.scalar(
            select(func.count(Event.seq)).where(
                Event.run_id == run_id, Event.type == "node.dispatched"
            )
        ) == 0
        ledger = session.scalar(select(CostLedger).where(CostLedger.run_id == run_id))
        assert ledger.actual_usd == 0


def test_wall_clock_budget_fails_before_model_call(harness):
    factory, engine = harness
    node = activity_node("slow")
    node["resolved_agent"]["resource_limits"]["max_wall_clock_s"] = 60
    run_id = create_run(factory, [node])
    with factory() as session:
        run = session.scalar(select(Run).where(Run.run_id == run_id))
        graph = dict(run.graph)
        graph["limits"] = {"max_cost_usd": 5.0, "max_wall_clock_s": 1}
        run.graph = graph
        session.commit()
    engine.start_run(run_id)

    assert engine.wait_for_terminal(run_id, 3) == "failed"
    with factory() as session:
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert attempt.error_class == "budget_exceeded"
        assert attempt.output_ref is None
        event = session.scalar(
            select(Event).where(Event.run_id == run_id, Event.type == "attempt.failed")
        )
        assert event.payload["reason"] == "wall_clock_exceeded"


def test_tenant_cap_leaves_capacity_for_another_tenant(tmp_path, monkeypatch):
    monkeypatch.setattr(
        execution_module,
        "settings",
        replace(
            execution_module.settings,
            tenant_model_concurrency=1,
            global_model_concurrency=2,
        ),
    )
    database = create_engine(
        f"sqlite:///{tmp_path / 'fairness.db'}",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(database)
    factory = sessionmaker(bind=database, expire_on_commit=False)
    engine = LocalEngine(
        session_factory=factory,
        artifact_root=tmp_path / "fairness-artifacts",
        start_reaper=False,
        max_workers=6,
    )
    try:
        tenant_a = start(
            factory,
            engine,
            [
                activity_node("a1", policy={"latency_s": 0.6}),
                activity_node("a2", policy={"latency_s": 0.6}),
            ],
            tenant_id="tenant-a",
        )
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            with factory() as session:
                first = session.scalar(
                    select(NodeAttempt).where(
                        NodeAttempt.run_id == tenant_a, NodeAttempt.node_id == "a1"
                    )
                )
                if first:
                    break
            time.sleep(0.01)
        assert first is not None
        tenant_b = start(
            factory,
            engine,
            [activity_node("b1", policy={"latency_s": 0.6})],
            tenant_id="tenant-b",
        )

        assert engine.wait_for_terminal(tenant_a, 4) == "succeeded"
        assert engine.wait_for_terminal(tenant_b, 4) == "succeeded"
        with factory() as session:
            a1 = session.scalar(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == tenant_a, NodeAttempt.node_id == "a1"
                )
            )
            a2 = session.scalar(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == tenant_a, NodeAttempt.node_id == "a2"
                )
            )
            b1 = session.scalar(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == tenant_b, NodeAttempt.node_id == "b1"
                )
            )
            assert a2.started_at >= a1.finished_at
            assert b1.started_at < a1.finished_at
            assert a1.started_at < b1.finished_at
    finally:
        engine.close()
        database.dispose()
