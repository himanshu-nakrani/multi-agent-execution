from __future__ import annotations

import threading
import time
import uuid
from typing import Any

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from app.db import Base
from app.execution import ExecutionError, LocalEngine
from app.models import Approval, CostLedger, Effect, Event, NodeAttempt, OutboxEntry, Run
from app.projection import build_run_view


OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"value": {"type": "string"}},
    "required": ["value"],
    "additionalProperties": False,
}
INPUT_SCHEMA = {
    "type": "object",
    "properties": {"topic": {"type": "string"}},
    "required": ["topic"],
}
_UNSET = object()


def activity_node(
    node_id: str,
    *,
    depends_on: list[str] | None = None,
    optional_depends_on: list[str] | None = None,
    policy: dict[str, Any] | None = None,
    effect: dict[str, Any] | None = None,
    input_schema: Any = _UNSET,
    output_schema: Any = _UNSET,
) -> dict[str, Any]:
    node = {
        "id": node_id,
        "agent": f"{node_id}@1",
        "type": "activity",
        "tools": [],
        "depends_on": depends_on or [],
        "optional_depends_on": optional_depends_on or [],
        "effect": effect,
        "resolved_agent": {
            "id": node_id,
            "revision": 1,
            "input_schema": INPUT_SCHEMA,
            "output_schema": OUTPUT_SCHEMA,
            "tool_allowlist": [],
            "resource_limits": {
                "estimated_cost_usd": 0.01,
                "model": "mock-pinned",
                "tokens_in": 10,
                "tokens_out": 5,
            },
            "model_policy": {"output": {"value": node_id}, **(policy or {})},
        },
    }
    if input_schema is not _UNSET:
        node["input_schema"] = input_schema
    if output_schema is not _UNSET:
        node["output_schema"] = output_schema
    return node


def approval_node(
    node_id: str = "review",
    *,
    depends_on: list[str] | None = None,
    optional_depends_on: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "id": node_id,
        "agent": None,
        "type": "approval",
        "tools": [],
        "depends_on": depends_on or [],
        "optional_depends_on": optional_depends_on or [],
        "effect": None,
        "resolved_agent": None,
    }


def effect_spec(mode: str = "dedup", *, lose_ack: bool = False) -> dict[str, Any]:
    return {
        "destination": "mock-outbox",
        "operation": "publish",
        "mode": mode,
        "lose_ack": lose_ack,
        "crash_after_accept": False,
    }


def create_run(
    factory,
    nodes: list[dict[str, Any]],
    *,
    inputs: dict[str, Any] | None = None,
) -> str:
    run_id = f"run_{uuid.uuid4().hex}"
    with factory() as session:
        session.add(
            Run(
                run_id=run_id,
                engine_id=f"local-{run_id}",
                tenant_id="tenant-a",
                workflow_id="wf-local-regressions",
                workflow_revision=1,
                status="queued",
                inputs=inputs if inputs is not None else {"topic": "durable execution"},
                pinned={
                    "agents": {
                        node["agent"]: node["resolved_agent"]
                        for node in nodes
                        if node.get("type") != "approval"
                    },
                    "policies": {"approval_ttl_seconds": 60},
                },
                graph={
                    "name": "local-regressions",
                    "nodes": nodes,
                    "limits": {"max_cost_usd": 5.0, "max_wall_clock_s": 90000},
                },
                started_by="author-a",
                cost_reserved=5.0,
            )
        )
        session.commit()
    return run_id


def start(factory, engine: LocalEngine, nodes: list[dict[str, Any]]) -> str:
    run_id = create_run(factory, nodes)
    engine.start_run(run_id)
    return run_id


def wait_status(
    factory, engine: LocalEngine, run_id: str, *statuses: str, timeout: float = 4
) -> str:
    deadline = time.monotonic() + timeout
    status = None
    while time.monotonic() < deadline:
        with factory() as session:
            status = session.scalar(select(Run.status).where(Run.run_id == run_id))
        if status in statuses:
            return str(status)
        time.sleep(0.01)
    raise AssertionError(
        f"run did not reach {statuses}: status={status!r}, error={engine.last_scheduler_error!r}"
    )


def wait_effect(
    factory, engine: LocalEngine, run_id: str, node_id: str, status: str, timeout: float = 4
) -> Effect:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with factory() as session:
            effect = session.scalar(
                select(Effect).where(Effect.run_id == run_id, Effect.node_id == node_id)
            )
            if effect is not None and effect.status == status:
                session.expunge(effect)
                return effect
        time.sleep(0.01)
    raise AssertionError(
        f"effect {node_id} did not reach {status}: error={engine.last_scheduler_error!r}"
    )


@pytest.fixture
def harness(tmp_path):
    database = create_engine(
        f"sqlite:///{tmp_path / 'local-regressions.db'}",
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


def test_public_effect_path_settles_actual_cost_exactly_once(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node(
                "publish",
                policy={"actual_cost_usd": 0.02},
                effect=effect_spec(),
            )
        ],
    )

    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    with factory() as session:
        ledger = list(
            session.scalars(
                select(CostLedger).where(CostLedger.run_id == run_id).order_by(CostLedger.id)
            )
        )
        assert len(ledger) == 2
        assert (ledger[0].reserved_usd, ledger[0].actual_usd) == (0.01, 0)
        assert (ledger[1].reserved_usd, ledger[1].actual_usd) == (0, 0.02)
        assert session.get(Run, run_id).cost_spent == pytest.approx(0.02)
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "attempt.succeeded"
            )
        ) == 1


def test_approval_waits_for_independent_effect_attempt(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node(
                "slow-publish",
                policy={"latency_s": 0.2},
                effect=effect_spec(),
            ),
            activity_node("draft"),
            approval_node(depends_on=["draft"]),
            activity_node("after-review", depends_on=["review"]),
        ],
    )

    wait_status(factory, engine, run_id, "waiting_for_approval")
    with factory() as session:
        slow_effect = session.scalar(
            select(Effect).where(Effect.run_id == run_id, Effect.node_id == "slow-publish")
        )
        slow_attempt = session.scalar(
            select(NodeAttempt).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "slow-publish"
            )
        )
        revision = session.get(Run, run_id).artifact_revision
        assert slow_effect is not None and slow_effect.status == "confirmed"
        assert slow_attempt.status == "succeeded"

    engine.decide(run_id, revision, "approve", "reviewer-a", request_id="decision-a")
    assert engine.wait_for_terminal(run_id, 4) == "succeeded"


def test_cancellation_after_claim_still_confirms_publication(harness, monkeypatch):
    factory, engine = harness
    publish_entered = threading.Event()
    release_publish = threading.Event()
    real_publish = engine.outbox.publish

    def gated_publish(**kwargs):
        publish_entered.set()
        if not release_publish.wait(timeout=4):
            raise TimeoutError("test did not release publish")
        return real_publish(**kwargs)

    monkeypatch.setattr(engine.outbox, "publish", gated_publish)
    run_id = start(factory, engine, [activity_node("publish", effect=effect_spec())])
    try:
        assert publish_entered.wait(timeout=4)
        wait_effect(factory, engine, run_id, "publish", "started")
        engine.cancel(run_id, request_id="cancel-a")
        assert engine.wait_for_terminal(run_id, 2) == "cancelled"
    finally:
        release_publish.set()

    wait_effect(factory, engine, run_id, "publish", "confirmed")
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        confirmed = session.scalar(
            select(Event).where(Event.run_id == run_id, Event.type == "effect.confirmed")
        )
        assert effect.status == "confirmed"
        assert attempt.status == "cancelled"
        assert confirmed.payload["run_status"] == "cancelled"
        assert session.scalar(select(func.count(OutboxEntry.id))) == 1


def test_two_uncertain_effects_resume_only_after_both_reconcile(harness, monkeypatch):
    factory, engine = harness
    both_publishing = threading.Barrier(2)
    real_publish = engine.outbox.publish

    def synchronized_publish(**kwargs):
        both_publishing.wait(timeout=4)
        return real_publish(**kwargs)

    monkeypatch.setattr(engine.outbox, "publish", synchronized_publish)
    run_id = start(
        factory,
        engine,
        [
            activity_node(
                "first", effect=effect_spec("non_confirmable", lose_ack=True)
            ),
            activity_node(
                "second", effect=effect_spec("non_confirmable", lose_ack=True)
            ),
        ],
    )
    wait_status(factory, engine, run_id, "needs_reconciliation")
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        with factory() as session:
            effects = list(session.scalars(select(Effect).where(Effect.run_id == run_id)))
        if len(effects) == 2 and all(effect.status == "uncertain" for effect in effects):
            break
        time.sleep(0.01)
    else:
        raise AssertionError("both effects did not become uncertain")

    keys = {effect.node_id: effect.effect_key for effect in effects}
    engine.reconcile(
        run_id,
        keys["first"],
        "confirmed",
        evidence="receipt-first",
        actor="operator-a",
        request_id="reconcile-first",
    )
    with factory() as session:
        assert session.get(Run, run_id).status == "needs_reconciliation"
        first_seq = session.get(Run, run_id).last_event_seq

    engine.reconcile(
        run_id,
        keys["first"],
        "confirmed",
        evidence="different-evidence-is-a-replay",
        actor="operator-a",
        request_id="reconcile-first",
    )
    with factory() as session:
        assert session.get(Run, run_id).last_event_seq == first_seq
    with pytest.raises(ExecutionError) as conflict:
        engine.reconcile(run_id, keys["first"], "abandoned", reason="conflict")
    assert conflict.value.status_code == 409

    engine.reconcile(
        run_id,
        keys["second"],
        "confirmed",
        evidence="receipt-second",
        actor="operator-b",
        request_id="reconcile-second",
    )
    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    with factory() as session:
        events = list(
            session.scalars(
                select(Event)
                .where(Event.run_id == run_id, Event.type == "effect.reconciled")
                .order_by(Event.seq)
            )
        )
        assert [event.payload["actor"] for event in events] == ["operator-a", "operator-b"]


def test_effect_confirmation_does_not_resume_with_another_uncertain_effect(
    harness, monkeypatch
):
    factory, engine = harness
    slow_entered = threading.Event()
    allow_uncertain = threading.Event()
    release_slow = threading.Event()
    real_publish = engine.outbox.publish

    def gated_publish(**kwargs):
        if kwargs["node_id"] == "slow":
            slow_entered.set()
            if not release_slow.wait(timeout=4):
                raise TimeoutError("test did not release slow publish")
        else:
            if not slow_entered.wait(timeout=4) or not allow_uncertain.wait(timeout=4):
                raise TimeoutError("test did not coordinate uncertain publish")
        return real_publish(**kwargs)

    monkeypatch.setattr(engine.outbox, "publish", gated_publish)
    run_id = start(
        factory,
        engine,
        [
            activity_node("slow", effect=effect_spec("dedup")),
            activity_node(
                "uncertain",
                effect=effect_spec("non_confirmable", lose_ack=True),
            ),
        ],
    )
    try:
        assert slow_entered.wait(timeout=4)
        allow_uncertain.set()
        wait_status(factory, engine, run_id, "needs_reconciliation")
        uncertain = wait_effect(factory, engine, run_id, "uncertain", "uncertain")
    finally:
        allow_uncertain.set()
        release_slow.set()

    wait_effect(factory, engine, run_id, "slow", "confirmed")
    with factory() as session:
        assert session.get(Run, run_id).status == "needs_reconciliation"

    engine.reconcile(
        run_id,
        uncertain.effect_key,
        "confirmed",
        evidence="operator-receipt",
        actor="operator-a",
    )
    assert engine.wait_for_terminal(run_id, 4) == "succeeded"


def test_recovery_starts_queued_run_without_attempts_idempotently(harness):
    factory, engine = harness
    run_id = create_run(factory, [activity_node("work")])

    engine.recover()
    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    engine.recover()
    with factory() as session:
        assert session.scalar(
            select(func.count(NodeAttempt.ordinal)).where(NodeAttempt.run_id == run_id)
        ) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "run.started"
            )
        ) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "node.dispatched"
            )
        ) == 1


def test_duplicate_decision_is_noop_after_run_advances_and_conflict_is_409(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [activity_node("draft"), approval_node(depends_on=["draft"])],
    )
    wait_status(factory, engine, run_id, "waiting_for_approval")
    with factory() as session:
        revision = session.get(Run, run_id).artifact_revision
        draft_hash = session.scalar(
            select(NodeAttempt.output_hash).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "draft"
            )
        )
        assert revision == draft_hash  # exactly one total dependency uses the shortcut

    engine.decide(run_id, revision, "approve", "reviewer-a", request_id="decision-a")
    assert engine.wait_for_terminal(run_id, 4) == "succeeded"
    with factory() as session:
        first_seq = session.get(Run, run_id).last_event_seq

    engine.decide(run_id, revision, "approve", "reviewer-a", request_id="decision-a")
    with factory() as session:
        assert session.get(Run, run_id).last_event_seq == first_seq
        assert session.scalar(select(func.count(Approval.id))) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "approval.decided"
            )
        ) == 1

    with pytest.raises(ExecutionError) as conflict:
        engine.decide(run_id, revision, "reject", "reviewer-a", request_id="decision-b")
    assert conflict.value.status_code == 409


@pytest.mark.parametrize("optional_fails", [False, True])
def test_approval_revision_covers_optional_hash_or_missing_marker(harness, optional_fails):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node("required"),
            activity_node("optional", policy={"fail": optional_fails}),
            approval_node(
                depends_on=["required"], optional_depends_on=["optional"]
            ),
        ],
    )
    wait_status(factory, engine, run_id, "waiting_for_approval")
    with factory() as session:
        run = session.get(Run, run_id)
        required_hash = session.scalar(
            select(NodeAttempt.output_hash).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "required"
            )
        )
        requested = session.scalar(
            select(Event).where(
                Event.run_id == run_id, Event.type == "approval.requested"
            )
        )
        optional_input = requested.payload["input_manifest"]["optional"]
        assert run.artifact_revision != required_hash
        if optional_fails:
            assert optional_input == {"missing_optional": True}
            assert requested.payload["missing_optional"] == ["optional"]
        else:
            optional_hash = session.scalar(
                select(NodeAttempt.output_hash).where(
                    NodeAttempt.run_id == run_id, NodeAttempt.node_id == "optional"
                )
            )
            assert optional_input["output_hash"] == optional_hash


@pytest.mark.parametrize("override", ["input", "output"])
def test_node_schema_narrowing_is_enforced_at_activity_boundary(harness, override):
    factory, engine = harness
    if override == "input":
        node = activity_node(
            "work",
            input_schema={
                "type": "object",
                "properties": {"topic": {"type": "integer"}},
                "required": ["topic"],
            },
        )
        expected = "input_schema_invalid"
    else:
        node = activity_node(
            "work",
            output_schema={
                "type": "object",
                "properties": {"value": {"type": "integer"}},
                "required": ["value"],
            },
        )
        expected = "output_schema_invalid"
    run_id = start(factory, engine, [node])

    assert engine.wait_for_terminal(run_id, 4) == "failed"
    with factory() as session:
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert attempt.error_class == expected


@pytest.mark.parametrize("override", ["input", "output"])
def test_explicit_none_schema_override_uses_agent_schema(harness, override):
    factory, engine = harness
    inputs = {"topic": "durable execution"}
    if override == "input":
        node = activity_node("work", input_schema=None)
        inputs = {"topic": 7}
        expected = "input_schema_invalid"
    else:
        node = activity_node("work", output_schema=None, policy={"output": {"value": 7}})
        expected = "output_schema_invalid"
    run_id = create_run(factory, [node], inputs=inputs)
    engine.start_run(run_id)

    assert engine.wait_for_terminal(run_id, 4) == "failed"
    with factory() as session:
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert attempt.error_class == expected


def test_abandoned_reconciliation_records_actor_and_same_resolution_replays(harness):
    factory, engine = harness
    run_id = start(
        factory,
        engine,
        [
            activity_node(
                "publish", effect=effect_spec("non_confirmable", lose_ack=True)
            )
        ],
    )
    wait_status(factory, engine, run_id, "needs_reconciliation")
    effect = wait_effect(factory, engine, run_id, "publish", "uncertain")

    engine.reconcile(
        run_id,
        effect.effect_key,
        "abandoned",
        reason="duplicate-risk",
        actor="operator-a",
        request_id="abandon-a",
    )
    assert engine.wait_for_terminal(run_id, 4) == "abandoned"
    with factory() as session:
        first_seq = session.get(Run, run_id).last_event_seq
        event = session.scalar(
            select(Event).where(
                Event.run_id == run_id, Event.type == "effect.reconciled"
            )
        )
        assert event.payload["actor"] == "operator-a"

    engine.reconcile(
        run_id,
        effect.effect_key,
        "abandoned",
        reason="replay-with-different-reason",
        actor="operator-a",
        request_id="abandon-a",
    )
    with factory() as session:
        assert session.get(Run, run_id).last_event_seq == first_seq
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "effect.reconciled"
            )
        ) == 1


def test_optional_failure_payload_and_completed_nodes_exclude_failed_node(harness):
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
        succeeded = session.scalar(
            select(Event).where(Event.run_id == run_id, Event.type == "run.succeeded")
        )
        dispatched = session.scalar(
            select(Event).where(
                Event.run_id == run_id,
                Event.type == "node.dispatched",
                Event.payload["node_id"].as_string() == "join",
            )
        )
        join = session.scalar(
            select(NodeAttempt).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "join"
            )
        )
        assert succeeded.payload["completed_nodes"] == ["required", "join"]
        assert dispatched.payload["missing_optional"] == ["optional"]
        assert dispatched.payload["input_manifest"]["optional"] == {"missing_optional": True}
        assert join.input_manifest["optional"] == {"missing_optional": True}
        assert build_run_view(session, run_id, "tenant-a")["completed_nodes"] == [
            "required",
            "join",
        ]
