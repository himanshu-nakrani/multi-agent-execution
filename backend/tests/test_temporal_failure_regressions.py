from __future__ import annotations

import asyncio
import copy
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import func, select
from temporalio.client import WorkflowExecutionStatus
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

import app.temporal as temporal_module
import app.worker as worker_module
from app.activities import InputValidationError
from app.contracts import derive_effect_key
from app.models import CostLedger, Effect, Event, NodeAttempt, OutboxEntry, Run
from app.temporal import (
    AGENT_ACTIVITY,
    BEGIN_APPROVAL_ACTIVITY,
    DECIDE_ACTIVITY,
    DECISION_SIGNAL,
    EFFECT_ACTIVITY,
    EXPIRE_APPROVAL_ACTIVITY,
    FINISH_ACTIVITY,
    RECONCILE_SIGNAL,
    RESOLVE_EFFECT_ACTIVITY,
    START_ACTIVITY,
    UNCERTAIN_ACTIVITY,
    WORKFLOW_NAME,
    ExecutionWorkflow,
    GatewayError,
    TemporalGateway,
    activity_error_info,
    approval_revision,
    retry_policy_for_node,
    signal_request_hash,
)
from test_temporal import (
    activity_node,
    agent_payload,
    approval_node,
    create_run,
    effect_spec,
    execute_agent,
    harness,
    identity,
)


class _Bridge:
    def call(self, coroutine, timeout):
        return asyncio.run(coroutine)

    def close(self) -> None:
        pass


def _gateway(factory, client) -> TemporalGateway:
    gateway = TemporalGateway(
        session_factory=factory,
        client=client,
        observation_timeout=0.01,
    )
    gateway._bridge = _Bridge()
    return gateway


def test_duplicate_timeout_preserves_owner_and_recovers_late_receipt(harness, monkeypatch):
    factory, activities = harness
    run_id = create_run(
        factory,
        [activity_node("publish", effect=effect_spec("dedup"))],
    )
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "publish")
    agent = execute_agent(activities, payload)
    body = {**payload, "agent_result": agent, "artifact_revision": agent["output_hash"]}
    key = derive_effect_key("tenant-a", run_id, "publish", "publish")
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.effect_key == key))
        effect.status = "started"
        effect.claim_ordinal = agent["ordinal"]
        effect.claim_lease_id = agent["lease_id"]
        session.commit()

    monkeypatch.setattr(worker_module, "DUPLICATE_CLAIM_TIMEOUT_SECONDS", 0.0)
    monkeypatch.setattr(worker_module, "DUPLICATE_CLAIM_POLL_SECONDS", 0.0)

    pending = activities.execute_effect(body)

    assert pending["status"] == "pending"
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.effect_key == key))
        assert effect.status == "started"
        assert (effect.claim_ordinal, effect.claim_lease_id) == (
            agent["ordinal"],
            agent["lease_id"],
        )
        assert session.get(Run, run_id).status == "running"
        assert session.scalar(select(func.count(OutboxEntry.id))) == 0

    # The original owner publishes after the old five-second recovery point.
    activities.outbox.publish(
        tenant_id="tenant-a",
        run_id=run_id,
        node_id="publish",
        operation="publish",
        destination="mock-outbox",
        mode="dedup",
        artifact_revision=agent["output_hash"],
        payload={
            "output_ref": agent["output_ref"],
            "output_hash": agent["output_hash"],
        },
        effect_key=key,
    )
    recovered = activities.execute_effect(body)

    assert recovered["status"] == "succeeded"
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.effect_key == key))
        assert effect.status == "confirmed"
        assert (effect.claim_ordinal, effect.claim_lease_id) == (
            agent["ordinal"],
            agent["lease_id"],
        )
        assert session.scalar(select(func.count(OutboxEntry.id))) == 1


@pytest.mark.asyncio
async def test_confirmable_effect_timeout_and_pending_are_redriven(monkeypatch):
    workflow = ExecutionWorkflow()
    workflow._manifest = {"run_id": "run-1", "tenant_id": "tenant-a"}
    node = activity_node("publish", effect=effect_spec("dedup"))
    agent = {
        "output_ref": "artifact:///output",
        "output_hash": "hash-output",
        "ordinal": 1,
        "lease_id": "lease-1",
    }
    responses = iter(
        [
            {"status": "pending"},
            TimeoutError("activity deadline exhausted"),
            {"status": "succeeded", "output_hash": "hash-output"},
        ]
    )
    effect_payloads = []
    uncertain = []

    async def fake_activity(name, payload, **kwargs):
        if name == AGENT_ACTIVITY:
            return agent
        if name == EFFECT_ACTIVITY:
            effect_payloads.append(copy.deepcopy(payload))
            response = next(responses)
            if isinstance(response, Exception):
                raise response
            return response
        if name == UNCERTAIN_ACTIVITY:
            uncertain.append(payload)
            return {"status": "needs_reconciliation"}
        raise AssertionError(name)

    workflow._activity = fake_activity
    monkeypatch.setattr(temporal_module, "EFFECT_PENDING_RETRY_SECONDS", 0.0)

    result = await workflow._run_node(node, {}, {})

    assert result["status"] == "succeeded"
    assert len(effect_payloads) == 3
    assert effect_payloads[1:] == effect_payloads[:-1]
    assert uncertain == []


@pytest.mark.parametrize("pending_decision", [False, True])
@pytest.mark.asyncio
async def test_nonterminal_approval_expiry_redrives_or_resumes(monkeypatch, pending_decision):
    fixed = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(temporal_module.workflow, "now", lambda: fixed)

    async def expire_wait(*args, **kwargs):
        raise asyncio.TimeoutError

    monkeypatch.setattr(temporal_module.workflow, "wait_condition", expire_wait)
    workflow = ExecutionWorkflow()
    node = approval_node("review")
    workflow._manifest = {
        "run_id": "run-1",
        "tenant_id": "tenant-a",
        "task_queue": "execution",
        "inputs": {},
        "graph": {"nodes": [node]},
        "pinned": {"policies": {"approval_ttl_seconds": 60}},
    }
    revision = approval_revision(node, {})
    calls = []

    async def fake_activity(name, payload, **kwargs):
        calls.append(name)
        if name == BEGIN_APPROVAL_ACTIVITY:
            return {"ordinal": 1, "lease_id": "lease-1"}
        if name == EXPIRE_APPROVAL_ACTIVITY:
            return {
                "status": "running",
                "attempt_status": "succeeded",
                "output_ref": "artifact:///approval",
                "output_hash": "hash-approval",
            }
        if name == DECIDE_ACTIVITY:
            return {
                "run_status": "running",
                "output_ref": "artifact:///approval",
                "output_hash": "hash-approval",
            }
        raise AssertionError(name)

    workflow._activity = fake_activity
    if pending_decision:
        pending = {
            "request_id": "decision-1",
            "decision": "approve",
            "artifact_revision": revision,
            "actor": "reviewer-a",
        }
        workflow._retry_requests["decision-1"] = (workflow._decisions, pending)

    result = await workflow._run_approval(node)

    assert result is None
    assert calls.count(BEGIN_APPROVAL_ACTIVITY) == 1
    assert calls.count(EXPIRE_APPROVAL_ACTIVITY) == 1
    assert calls.count(DECIDE_ACTIVITY) == (1 if pending_decision else 0)
    assert workflow._results["review"] == {
        "status": "succeeded",
        "output_ref": "artifact:///approval",
        "output_hash": "hash-approval",
        "reserved_usd": 0.0,
    }
    if pending_decision:
        assert workflow.observation("decision-1")["accepted"] is True


@pytest.mark.asyncio
async def test_execute_does_not_close_or_rebegin_on_nonterminal_expiry(monkeypatch):
    workflow = ExecutionWorkflow()
    node = approval_node("review")
    workflow._manifest = {
        "run_id": "run-1",
        "tenant_id": "tenant-a",
        "inputs": {},
        "graph": {"nodes": [node]},
        "pinned": {},
    }
    activities = []

    async def fake_activity(name, payload, **kwargs):
        activities.append(name)
        return {"status": "running"}

    approval_calls = 0

    async def fake_approval(node):
        nonlocal approval_calls
        approval_calls += 1
        return {"status": "running", "node_id": node["id"]}

    class StopLoop(Exception):
        pass

    async def stop_wait(*args, **kwargs):
        raise StopLoop

    workflow._activity = fake_activity
    workflow._run_approval = fake_approval
    monkeypatch.setattr(temporal_module.workflow, "wait_condition", stop_wait)

    with pytest.raises(StopLoop):
        await workflow._execute()

    assert approval_calls == 1
    assert activities == [START_ACTIVITY]


@pytest.mark.asyncio
async def test_decision_after_nonterminal_expiry_resumes_dependents(monkeypatch):
    fixed = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(temporal_module.workflow, "now", lambda: fixed)
    workflow = ExecutionWorkflow()
    review = approval_node("review")
    child = activity_node("child", depends_on=["review"])
    workflow._manifest = {
        "run_id": "run-1",
        "tenant_id": "tenant-a",
        "task_queue": "execution",
        "inputs": {},
        "graph": {
            "nodes": [review, child],
            "limits": {"max_cost_usd": 5.0, "max_wall_clock_s": 90000},
        },
        "pinned": {"policies": {"approval_ttl_seconds": 60}},
    }
    workflow._started_at = fixed
    revision = approval_revision(review, {})
    calls = []

    async def fake_activity(name, payload, **kwargs):
        calls.append(name)
        if name == START_ACTIVITY:
            return {"status": "running"}
        if name == BEGIN_APPROVAL_ACTIVITY:
            return {"ordinal": 1, "lease_id": "approval-lease"}
        if name == EXPIRE_APPROVAL_ACTIVITY:
            return {"status": "running", "attempt_status": "waiting"}
        if name == DECIDE_ACTIVITY:
            return {
                "run_status": "running",
                "output_ref": "artifact:///approval",
                "output_hash": "hash-approval",
            }
        if name == AGENT_ACTIVITY:
            return {
                "status": "succeeded",
                "node_id": payload["node_id"],
                "output_ref": "artifact:///child",
                "output_hash": "hash-child",
                "reserved_usd": 0,
                "node_reserved_usd": 0,
            }
        if name == FINISH_ACTIVITY:
            return {"status": "succeeded"}
        raise AssertionError(name)

    async def wait_for_signal(predicate, timeout=None, **kwargs):
        if timeout is not None:
            raise asyncio.TimeoutError
        while not predicate():
            await asyncio.sleep(0)

    workflow._activity = fake_activity
    monkeypatch.setattr(temporal_module.workflow, "wait_condition", wait_for_signal)
    execution = asyncio.create_task(workflow._execute())

    async def expiry_parked():
        while workflow._approval_wait is None:
            await asyncio.sleep(0)

    await asyncio.wait_for(expiry_parked(), timeout=1)
    decision = {
        "request_id": "late-decision",
        "decision": "approve",
        "artifact_revision": revision,
        "actor": "reviewer-a",
    }
    decision["request_hash"] = signal_request_hash(
        "run-1", DECISION_SIGNAL, decision
    )
    workflow.decision(decision)
    result = await asyncio.wait_for(execution, timeout=1)

    assert result["status"] == "succeeded"
    assert calls.count(BEGIN_APPROVAL_ACTIVITY) == 1
    assert calls.count(EXPIRE_APPROVAL_ACTIVITY) == 1
    assert calls.count(DECIDE_ACTIVITY) == 1
    assert calls.count(AGENT_ACTIVITY) == 1
    assert workflow._results["child"]["status"] == "succeeded"
    assert workflow._approval is None
    assert workflow._approval_wait is None
    assert workflow.observation("late-decision")["accepted"] is True


@pytest.mark.asyncio
async def test_approval_processes_independent_reconciliation_then_decision(monkeypatch):
    fixed = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(temporal_module.workflow, "now", lambda: fixed)
    workflow = ExecutionWorkflow()
    review = approval_node("review")
    publish = activity_node("publish", effect=effect_spec("dedup"))
    child = activity_node("child", depends_on=["review", "publish"])
    workflow._manifest = {
        "run_id": "run-1",
        "tenant_id": "tenant-a",
        "task_queue": "execution",
        "inputs": {},
        "graph": {
            "nodes": [review, publish, child],
            "limits": {"max_cost_usd": 5.0, "max_wall_clock_s": 90000},
        },
        "pinned": {"policies": {"approval_ttl_seconds": 60}},
    }
    workflow._started_at = fixed
    revision = approval_revision(review, {})
    workflow._approval = {
        "node_id": "review",
        "ordinal": 1,
        "lease_id": "approval-lease",
        "artifact_revision": revision,
        "expires_at": fixed + timedelta(seconds=60),
    }
    workflow._approval_wait = {
        "status": "needs_reconciliation",
        "node_id": "review",
    }
    effect_result = {
        "status": "needs_reconciliation",
        "node_id": "publish",
        "effect_key": "effect-publish",
        "ordinal": 1,
        "lease_id": "publish-lease",
        "output_ref": "artifact:///publish",
        "output_hash": "hash-publish",
        "node": publish,
    }
    workflow._reconciliation = {
        "node_id": "publish",
        "effect_key": "effect-publish",
        "result": effect_result,
    }
    reconciliation = {
        "request_id": "reconcile-1",
        "effect_key": "effect-publish",
        "resolution": "confirmed",
        "evidence": "receipt-1",
        "actor": "operator-a",
    }
    reconciliation["request_hash"] = signal_request_hash(
        "run-1", RECONCILE_SIGNAL, reconciliation
    )
    workflow.reconcile(reconciliation)
    decision = {
        "request_id": "decision-after-reconciliation",
        "decision": "approve",
        "artifact_revision": revision,
        "actor": "reviewer-a",
    }
    decision["request_hash"] = signal_request_hash(
        "run-1", DECISION_SIGNAL, decision
    )
    workflow.decision(decision)
    calls = []

    async def fake_activity(name, payload, **kwargs):
        calls.append(name)
        if name == START_ACTIVITY:
            return {"status": "needs_reconciliation"}
        if name == RESOLVE_EFFECT_ACTIVITY:
            return {
                "status": "succeeded",
                "run_status": "waiting_for_approval",
                "effect_key": "effect-publish",
                "output_ref": "artifact:///publish",
                "output_hash": "hash-publish",
            }
        if name == DECIDE_ACTIVITY:
            return {
                "run_status": "running",
                "output_ref": "artifact:///approval",
                "output_hash": "hash-approval",
            }
        if name == AGENT_ACTIVITY:
            return {
                "status": "succeeded",
                "node_id": payload["node_id"],
                "output_ref": "artifact:///child",
                "output_hash": "hash-child",
                "reserved_usd": 0,
                "node_reserved_usd": 0,
            }
        if name == FINISH_ACTIVITY:
            return {"status": "succeeded"}
        raise AssertionError(name)

    async def wait_for_signal(predicate, timeout=None, **kwargs):
        while not predicate():
            await asyncio.sleep(0)

    workflow._activity = fake_activity
    monkeypatch.setattr(temporal_module.workflow, "wait_condition", wait_for_signal)

    result = await asyncio.wait_for(workflow._execute(), timeout=1)

    assert result["status"] == "succeeded"
    assert calls.count(BEGIN_APPROVAL_ACTIVITY) == 0
    assert calls.count(RESOLVE_EFFECT_ACTIVITY) == 1
    assert calls.count(DECIDE_ACTIVITY) == 1
    assert calls.count(AGENT_ACTIVITY) == 1
    assert workflow._results["publish"]["status"] == "succeeded"
    assert workflow._results["review"]["status"] == "succeeded"
    assert workflow._results["child"]["status"] == "succeeded"
    assert workflow.observation("reconcile-1")["accepted"] is True
    assert workflow.observation("decision-after-reconciliation")["accepted"] is True


@pytest.mark.parametrize("signal_kind", ["decision", "resolution"])
def test_same_id_and_hash_with_changed_body_is_idempotency_conflict(signal_kind):
    workflow = ExecutionWorkflow()
    workflow._manifest = {"run_id": "run-1", "tenant_id": "tenant-a"}
    if signal_kind == "decision":
        signal = DECISION_SIGNAL
        payload = {
            "request_id": "request-1",
            "decision": "approve",
            "artifact_revision": "revision-1",
            "actor": "reviewer-a",
        }
        changed = {**payload, "decision": "reject"}
        send = workflow.decision
        queue = workflow._decisions
    else:
        signal = RECONCILE_SIGNAL
        payload = {
            "request_id": "request-1",
            "effect_key": "effect-1",
            "resolution": "confirmed",
            "evidence": "receipt-1",
            "actor": "operator-a",
        }
        changed = {
            **payload,
            "resolution": "abandoned",
            "evidence": None,
            "reason": "duplicate risk",
        }
        send = workflow.reconcile
        queue = workflow._reconciliations

    request_hash = signal_request_hash("run-1", signal, payload)
    payload["request_hash"] = request_hash
    changed["request_hash"] = request_hash
    send(payload)
    send(changed)

    assert len(queue) == 1
    observation = workflow.observation("request-1", request_hash)
    assert observation["status_code"] == 409
    assert observation["code"] == "idempotency_conflict"
    assert signal_request_hash(
        "run-1",
        signal,
        {**payload, "request_id": "another", "request_hash": "untrusted"},
    ) == request_hash


def test_invalid_input_is_nonretryable_with_one_attempt_and_reservation(harness):
    factory, activities = harness
    node = activity_node("work")
    node["input_schema"] = {
        "type": "object",
        "properties": {"needed": {"type": "string"}},
        "required": ["needed"],
    }
    run_id = create_run(factory, [node])
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "work")
    payload["input_manifest"] = {}

    assert "InputValidationError" in retry_policy_for_node(node).non_retryable_error_types
    with pytest.raises(InputValidationError):
        execute_agent(activities, payload)

    with factory() as session:
        assert session.scalar(select(func.count(NodeAttempt.ordinal))) == 1
        attempt = session.scalar(select(NodeAttempt))
        assert attempt.status == "failed"
        assert attempt.error_class == "input_schema_invalid"
        from app.models import CostLedger

        assert session.scalar(select(func.count(CostLedger.id))) == 1


def test_temporal_input_error_class_reuses_failed_dispatch(harness):
    factory, activities = harness
    node = activity_node("work")
    node["input_schema"] = {
        "type": "object",
        "properties": {"needed": {"type": "string"}},
        "required": ["needed"],
    }
    run_id = create_run(factory, [node])
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "work")
    payload["input_manifest"] = {}

    with pytest.raises(InputValidationError):
        execute_agent(activities, payload)

    class Wrapper(Exception):
        pass

    wrapped = Wrapper("activity failed")
    wrapped.cause = SimpleNamespace(
        type="InputValidationError", message="invalid input", details=[]
    )
    info = activity_error_info(wrapped)
    assert info["error_class"] == "input_schema_invalid"
    result = activities.record_node_failure(
        {
            **payload,
            "error_class": info["error_class"],
            "message": info["message"],
            "details": info,
        }
    )

    assert result["ordinal"] == 1
    assert result["error_class"] == "input_schema_invalid"
    with factory() as session:
        assert session.scalar(select(func.count(NodeAttempt.ordinal))) == 1
        assert session.scalar(select(func.count(CostLedger.id))) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "attempt.failed"
            )
        ) == 1


@pytest.mark.parametrize("rpc_failure", [False, True])
def test_unknown_observation_is_ambiguous_and_never_blind_signals(
    harness, rpc_failure
):
    factory, _ = harness
    run_id = create_run(factory, [approval_node("review")])
    with factory() as session:
        run = session.get(Run, run_id)
        run.status = "expired"
        run.artifact_revision = "revision-1"
        session.commit()

    class Handle:
        signals = 0

        async def query(self, *args, **kwargs):
            if rpc_failure:
                raise RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b"")
            return {"state": "unknown"}

        async def signal(self, *args, **kwargs):
            self.signals += 1

    handle = Handle()

    class Client:
        def get_workflow_handle(self, run_id):
            return handle

    gateway = _gateway(factory, Client())
    with pytest.raises(GatewayError) as caught:
        gateway.decide(
            run_id,
            "revision-1",
            "approve",
            "reviewer-a",
            request_id="stable-request",
        )

    assert caught.value.status_code == 504
    assert caught.value.code == "signal_observation_timeout"
    assert caught.value.details == {
        "run_id": run_id,
        "request_id": "stable-request",
    }
    assert handle.signals == 0


def test_outer_bridge_timeout_after_accepted_signal_is_ambiguous(harness):
    factory, _ = harness
    run_id = create_run(factory, [approval_node("review")])
    with factory() as session:
        session.get(Run, run_id).status = "running"
        session.commit()

    class Handle:
        def __init__(self):
            self.signals = 0
            self.accepted = None

        async def query(self, *args, **kwargs):
            await asyncio.Event().wait()

        async def signal(self, *args, **kwargs):
            self.signals += 1
            self.accepted.set()

    handle = Handle()

    class Client:
        def get_workflow_handle(self, run_id):
            return handle

    class TimeoutBridge:
        def call(self, coroutine, timeout):
            async def invoke():
                handle.accepted = asyncio.Event()
                task = asyncio.create_task(coroutine)
                await handle.accepted.wait()
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                raise TimeoutError("total bridge deadline")

            return asyncio.run(invoke())

        def close(self):
            pass

    gateway = TemporalGateway(session_factory=factory, client=Client())
    gateway._bridge = TimeoutBridge()
    with pytest.raises(GatewayError) as caught:
        gateway.cancel(run_id)

    assert handle.signals == 1
    assert caught.value.status_code == 504
    assert caught.value.code == "signal_observation_timeout"
    assert caught.value.details["run_id"] == run_id
    assert caught.value.details["request_id"]


def test_recover_isolates_and_aggregates_per_run_start_failures(
    harness, monkeypatch, caplog
):
    factory, _ = harness
    run_ids = [create_run(factory, [approval_node(f"review-{index}")]) for index in range(3)]
    with factory() as session:
        ordered = list(
            session.scalars(select(Run.run_id).where(Run.status == "queued").order_by(Run.created_at, Run.run_id))
        )
    failed = ordered[0]
    attempted = []

    def start(run_id):
        attempted.append(run_id)
        if run_id == failed:
            raise RuntimeError("start failed")

    gateway = TemporalGateway(session_factory=factory, client=object())
    monkeypatch.setattr(gateway, "start_run", start)
    caplog.set_level(logging.ERROR, logger="app.temporal")

    gateway.recover()

    assert attempted == ordered
    assert gateway.last_recovery_failures == [failed]
    assert "Temporal recovery failed for run IDs" in caplog.text
    assert failed in caplog.text


def test_closed_successful_workflow_id_is_not_duplicated_or_left_queued(harness):
    factory, _ = harness
    run_id = create_run(factory, [approval_node("review")])

    class Handle:
        async def describe(self):
            return SimpleNamespace(status=WorkflowExecutionStatus.COMPLETED)

        async def result(self):
            return {"status": "succeeded"}

    class Client:
        def __init__(self):
            self.policies = []

        async def start_workflow(self, *args, **kwargs):
            self.policies.append(kwargs["id_reuse_policy"])
            raise WorkflowAlreadyStartedError(kwargs["id"], WORKFLOW_NAME)

        def get_workflow_handle(self, run_id):
            return Handle()

    client = Client()
    gateway = _gateway(factory, client)
    gateway.start_run(run_id)

    assert client.policies == [WorkflowIDReusePolicy.REJECT_DUPLICATE]
    with factory() as session:
        run = session.get(Run, run_id)
        assert run.status == "succeeded"
        assert run.finished_at is not None
        event = session.scalar(select(Event).where(Event.run_id == run_id, Event.type == "run.succeeded"))
        assert event.payload["existing_execution"] is True


def test_failed_workflow_id_reuses_only_eligible_failed_execution(harness):
    factory, activities = harness
    run_id = create_run(factory, [approval_node("review")])

    class Handle:
        async def describe(self):
            return SimpleNamespace(status=WorkflowExecutionStatus.FAILED)

    class Client:
        def __init__(self):
            self.policies = []

        async def start_workflow(self, *args, **kwargs):
            self.policies.append(kwargs["id_reuse_policy"])
            if len(self.policies) == 1:
                raise WorkflowAlreadyStartedError(kwargs["id"], WORKFLOW_NAME)
            return SimpleNamespace()

        def get_workflow_handle(self, run_id):
            return Handle()

    client = Client()
    gateway = _gateway(factory, client)
    gateway.start_run(run_id)

    assert client.policies == [
        WorkflowIDReusePolicy.REJECT_DUPLICATE,
        WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
    ]
    # The accepted replacement claims the row through its normal start activity.
    activities.start_execution(identity(run_id))
    with factory() as session:
        assert session.get(Run, run_id).status == "running"


def test_completed_workflow_with_failed_application_result_recovers_failed(harness):
    factory, _ = harness
    run_id = create_run(factory, [approval_node("review")])

    class Handle:
        async def describe(self):
            return SimpleNamespace(status=WorkflowExecutionStatus.COMPLETED)

        async def result(self):
            return {"status": "failed", "error_class": "input_schema_invalid"}

    class Client:
        async def start_workflow(self, *args, **kwargs):
            raise WorkflowAlreadyStartedError(kwargs["id"], WORKFLOW_NAME)

        def get_workflow_handle(self, run_id):
            return Handle()

    gateway = _gateway(factory, Client())
    gateway.start_run(run_id)

    with factory() as session:
        run = session.get(Run, run_id)
        assert run.status == "failed"
        assert run.finished_at is not None
        event = session.scalar(
            select(Event).where(Event.run_id == run_id, Event.type == "run.failed")
        )
        assert event.payload["existing_execution"] is True
        assert event.payload["error_class"] == "input_schema_invalid"


@pytest.mark.parametrize("describe_failure", [False, True])
def test_unobserved_existing_workflow_status_leaves_run_queued(
    harness, describe_failure
):
    factory, _ = harness
    run_id = create_run(factory, [approval_node("review")])

    class Handle:
        async def describe(self):
            if describe_failure:
                raise RuntimeError("describe unavailable")
            return SimpleNamespace(status=None)

    class Client:
        async def start_workflow(self, *args, **kwargs):
            raise WorkflowAlreadyStartedError(kwargs["id"], WORKFLOW_NAME)

        def get_workflow_handle(self, run_id):
            return Handle()

    gateway = _gateway(factory, Client())
    with pytest.raises(GatewayError) as caught:
        gateway.start_run(run_id)

    assert caught.value.status_code == 504
    assert caught.value.code == "signal_observation_timeout"
    with factory() as session:
        run = session.get(Run, run_id)
        assert run.status == "queued"
        assert run.finished_at is None
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "run.failed"
            )
        ) == 0
