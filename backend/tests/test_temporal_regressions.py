from __future__ import annotations

import asyncio
import copy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier, Event as ThreadEvent
from types import SimpleNamespace

import pytest
from sqlalchemy import func, select
from temporalio.exceptions import ApplicationError

from app.activities import MockActivityFailure
from app.models import Approval, Effect, Event, IdempotencyRecord, NodeAttempt, OutboxEntry, Run
from app.temporal import (
    DECIDE_ACTIVITY,
    DECISION_SIGNAL,
    RESOLVE_EFFECT_ACTIVITY,
    ExecutionWorkflow,
    GatewayError,
    TemporalGateway,
    activity_error_info,
)
import app.worker as worker_module
from test_temporal import (
    activity_node,
    agent_payload,
    approval_node,
    create_run,
    effect_payload,
    effect_spec,
    execute_agent,
    harness,
    identity,
    outbox_count,
)


def test_committed_decision_retry_replays_after_state_advances(harness):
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
    payload = {
        **identity(run_id),
        **begun,
        "node_id": "review",
        "decision": "approve",
        "actor": "reviewer-a",
        "request_id": "decision-request-1",
    }
    payload = ExecutionWorkflow()._with_request_fingerprint(
        payload, "decision-request-1"
    )

    first = activities.record_decision(payload)
    expire_payload = {**identity(run_id), **begun, "node_id": "review"}
    assert activities.expire_approval(expire_payload) == {"status": "running"}

    with factory() as session:
        run = session.get(Run, run_id)
        run.status = "expired"
        run.approval_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        session.commit()

    assert activities.record_decision(copy.deepcopy(payload)) == first
    with factory() as session:
        assert session.get(Run, run_id).status == "expired"
        assert session.scalar(select(func.count(Approval.id))) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "approval.decided"
            )
        ) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "approval.expired"
            )
        ) == 0
        record = session.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.operation == f"temporal.activity:{DECIDE_ACTIVITY}"
            )
        )
        assert record.key == "decision-request-1"
        assert record.response_body == first
        assert len(record.request_hash) == 64

    with pytest.raises(ApplicationError) as conflict:
        activities.record_decision({**payload, "decision": "reject"})
    assert conflict.value.type == "idempotency_conflict"


def test_committed_reconciliation_retry_replays_result_and_actor_audit(harness):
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
    resolution = {
        **body,
        "effect_key": uncertain["effect_key"],
        "resolution": "confirmed",
        "evidence": "operator-receipt-1",
        "reason": None,
        "terminal_status": None,
        "actor": "operator-a",
        "request_id": "reconcile-request-1",
    }
    resolution = ExecutionWorkflow()._with_request_fingerprint(
        resolution, "reconcile-request-1"
    )

    first = activities.resolve_effect(resolution)
    with factory() as session:
        run = session.get(Run, run_id)
        run.status = "succeeded"
        session.commit()

    assert activities.resolve_effect(copy.deepcopy(resolution)) == first
    with factory() as session:
        assert session.get(Run, run_id).status == "succeeded"
        events = list(
            session.scalars(
                select(Event).where(
                    Event.run_id == run_id, Event.type == "effect.reconciled"
                )
            )
        )
        assert len(events) == 1
        assert events[0].payload["actor"] == "operator-a"
        assert events[0].payload["request_id"] == "reconcile-request-1"
        record = session.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.operation == f"temporal.activity:{RESOLVE_EFFECT_ACTIVITY}"
            )
        )
        assert record.key == "reconcile-request-1"
        assert record.response_body == first
    assert outbox_count(factory, run_id) == 1

    with pytest.raises(ApplicationError) as conflict:
        activities.resolve_effect({**resolution, "evidence": "different-receipt"})
    assert conflict.value.type == "idempotency_conflict"


def test_stable_duplicate_signal_requeues_retry_and_preserves_first_observation():
    workflow = ExecutionWorkflow()
    payload = {
        "request_id": "request-1",
        "request_hash": "hash-a",
        "decision": "approve",
    }
    workflow.decision(payload)
    workflow.decision(copy.deepcopy(payload))
    assert len(workflow._decisions) == 1

    pending = workflow._decisions.pop(0)
    workflow._retry_requests["request-1"] = (workflow._decisions, pending)
    workflow.decision(payload)
    assert len(workflow._decisions) == 1
    assert "request-1" not in workflow._retry_requests

    workflow._decisions.pop(0)
    workflow._complete("request-1", accepted=True, status="running")
    workflow._reject_observation(payload, {"code": "late_rejection"})
    workflow.decision(payload)
    assert workflow._decisions == []
    original = workflow.observation("request-1", "hash-a")
    assert original["accepted"] is True
    assert original["status"] == "running"

    workflow.decision({**payload, "request_hash": "hash-b", "decision": "reject"})
    conflict = workflow.observation("request-1", "hash-b")
    assert conflict["status_code"] == 409
    assert conflict["code"] == "idempotency_conflict"
    assert workflow.observation("request-1", "hash-a") == original


@pytest.mark.asyncio
async def test_duplicate_reconciliation_requeues_transient_failure_with_actor():
    workflow = ExecutionWorkflow()
    workflow._manifest = {"run_id": "run-1", "tenant_id": "tenant-a"}
    workflow._reconciliation = {
        "node_id": "publish",
        "effect_key": "effect-1",
        "result": {
            "node": activity_node("publish"),
            "ordinal": 1,
            "lease_id": "lease-1",
        },
    }
    payload = {
        "request_id": "request-reconcile",
        "request_hash": "hash-reconcile",
        "effect_key": "effect-1",
        "resolution": "confirmed",
        "evidence": "receipt-1",
        "actor": "operator-a",
    }
    workflow.reconcile(payload)
    calls = []

    async def fail_activity(name, activity_payload, **kwargs):
        calls.append((name, activity_payload))
        raise RuntimeError("temporary activity failure")

    workflow._activity = fail_activity
    await workflow._process_reconciliation({})

    assert workflow._reconciliations == []
    assert workflow.observation("request-reconcile", "hash-reconcile")["state"] == "pending"
    assert "request-reconcile" in workflow._retry_requests
    activity_payload = calls[0][1]
    assert activity_payload["request_id"] == "request-reconcile"
    assert len(activity_payload["request_hash"]) == 64
    assert activity_payload["actor"] == "operator-a"

    workflow.reconcile(payload)
    assert len(workflow._reconciliations) == 1
    assert "request-reconcile" not in workflow._retry_requests

    # A duplicate that arrived before the next failure is also enough to
    # requeue it; no third signal is required to unstrand the loop.
    workflow.reconcile(payload)
    await workflow._process_reconciliation({})
    assert len(workflow._reconciliations) == 1
    assert "request-reconcile" not in workflow._retry_requests
    assert len(calls) == 2


def test_recover_scans_only_queued_runs_after_closing_database_session(harness, monkeypatch):
    factory, _ = harness
    queued_id = create_run(factory, [approval_node("queued")])
    running_id = create_run(factory, [approval_node("running")])
    with factory() as session:
        session.get(Run, running_id).status = "running"
        session.commit()

    gateway = TemporalGateway(session_factory=factory, client=object())
    active_sessions = [0]

    class TrackingSession:
        def __init__(self):
            self.session = factory()

        def __enter__(self):
            active_sessions[0] += 1
            return self.session.__enter__()

        def __exit__(self, *args):
            try:
                return self.session.__exit__(*args)
            finally:
                active_sessions[0] -= 1

    started = []

    def tracking_factory():
        return TrackingSession()

    def fake_start(run_id):
        assert active_sessions[0] == 0
        started.append(run_id)

    monkeypatch.setattr(gateway, "_session_factory", tracking_factory)
    monkeypatch.setattr(gateway, "start_run", fake_start)
    gateway.recover()

    assert started == [queued_id]
    gateway.close()


def test_canonical_activity_error_reuses_failed_dispatch(harness):
    factory, activities = harness
    run_id = create_run(
        factory, [activity_node("work", policy={"fail": "first attempt"})]
    )
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "work")
    with pytest.raises(MockActivityFailure):
        execute_agent(activities, payload)

    stable = ApplicationError(
        "mock activity failure",
        {
            "status_code": 500,
            "code": "mock_failure",
            "error_class": "mock_failure",
            "details": {"origin": "adk"},
        },
        type="TemporalActivityFailure",
    )

    class Wrapper(Exception):
        pass

    wrapped = Wrapper("activity failed")
    wrapped.cause = stable
    info = activity_error_info(wrapped)
    assert info["error_class"] == "mock_failure"

    result = activities.record_node_failure(
        {
            **payload,
            "error_class": "TemporalActivityFailure",
            "message": info["message"],
            "details": info,
        }
    )
    assert result["ordinal"] == 1
    assert result["error_class"] == "mock_failure"
    with factory() as session:
        assert session.scalar(select(func.count(NodeAttempt.ordinal))) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "attempt.failed"
            )
        ) == 1


@pytest.mark.asyncio
async def test_worker_awaits_all_peer_tasks_before_executor_shutdown(monkeypatch, tmp_path):
    monkeypatch.setattr(
        worker_module,
        "settings",
        SimpleNamespace(
            temporal_host="localhost:7233",
            temporal_namespace="default",
            temporal_task_queue="worker-test",
            artifact_root=tmp_path,
            tenant_model_concurrency=2,
            global_model_concurrency=2,
        ),
    )
    events = []

    async def fake_connect(*args, **kwargs):
        return object()

    class FakeExecutor:
        def __init__(self, max_workers, thread_name_prefix):
            self.name = thread_name_prefix

        def shutdown(self, wait=True, cancel_futures=True):
            events.append(("executor", self.name))

    class FakeWorker:
        def __init__(self, client, **kwargs):
            self.queue = kwargs["task_queue"]
            self.stop = asyncio.Event()
            self.stopped = asyncio.Event()

        async def run(self):
            events.append(("run-start", self.queue))
            try:
                if self.queue == "worker-test":
                    raise RuntimeError("worker boom")
                await self.stop.wait()
            finally:
                events.append(("run-stop", self.queue))
                self.stopped.set()

        async def shutdown(self):
            events.append(("shutdown", self.queue))
            self.stop.set()
            await self.stopped.wait()

    monkeypatch.setattr(worker_module.Client, "connect", fake_connect)
    monkeypatch.setattr(worker_module, "Worker", FakeWorker)
    monkeypatch.setattr(worker_module, "ThreadPoolExecutor", FakeExecutor)

    with pytest.raises(RuntimeError, match="worker boom"):
        await worker_module._run_worker()

    queues = {"worker-test", "worker-test:model", "worker-test:tool", "worker-test:publish"}
    assert {value for kind, value in events if kind == "shutdown"} == queues
    assert {value for kind, value in events if kind == "run-stop"} == queues
    first_executor = min(
        index for index, (kind, _) in enumerate(events) if kind == "executor"
    )
    last_run_stop = max(
        index for index, (kind, _) in enumerate(events) if kind == "run-stop"
    )
    last_shutdown = max(
        index for index, (kind, _) in enumerate(events) if kind == "shutdown"
    )
    assert first_executor > last_run_stop
    assert first_executor > last_shutdown


def test_same_lease_duplicate_waits_for_shared_claim_result(harness, monkeypatch):
    factory, activities = harness
    run_id = create_run(
        factory,
        [activity_node("publish", effect=effect_spec("non_confirmable"))],
    )
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "publish")
    agent = execute_agent(activities, payload)
    body = effect_payload(payload, agent)

    claims = Barrier(2)
    real_claim = worker_module.claim_effect

    def synchronized_claim(*args, **kwargs):
        result = real_claim(*args, **kwargs)
        claims.wait(timeout=4)
        return result

    publish_entered = ThreadEvent()
    release_publish = ThreadEvent()
    real_publish = activities.outbox.publish

    def gated_publish(**kwargs):
        publish_entered.set()
        if not release_publish.wait(timeout=4):
            raise TimeoutError("test did not release publish")
        return real_publish(**kwargs)

    monkeypatch.setattr(worker_module, "claim_effect", synchronized_claim)
    monkeypatch.setattr(activities.outbox, "publish", gated_publish)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(activities.execute_effect, body) for _ in range(2)]
        try:
            assert publish_entered.wait(timeout=4)
        finally:
            release_publish.set()
        results = [future.result(timeout=4) for future in futures]

    assert [result["status"] for result in results] == ["succeeded", "succeeded"]
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert effect.status == "confirmed"
        assert attempt.status == "succeeded"
        assert session.get(Run, run_id).status == "running"
        assert session.scalar(select(func.count(OutboxEntry.id))) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "effect.confirmed"
            )
        ) == 1
        assert session.scalar(
            select(func.count(Event.event_id)).where(
                Event.run_id == run_id, Event.type == "attempt.succeeded"
            )
        ) == 1


def test_gateway_completed_observation_replay_does_not_signal_again(monkeypatch):
    class Handle:
        def __init__(self):
            self.signals = 0
            self.query_args = None

        async def query(self, name, **kwargs):
            self.query_args = kwargs["args"]
            return {
                "state": "completed",
                "request_id": "request-1",
                "accepted": True,
                "status": "running",
            }

        async def signal(self, *args, **kwargs):
            self.signals += 1

    class Client:
        def __init__(self):
            self.handle = Handle()

        def get_workflow_handle(self, run_id):
            return self.handle

    client = Client()
    gateway = TemporalGateway(client=client)
    monkeypatch.setattr(
        gateway,
        "_call",
        lambda operation, timeout=None: asyncio.run(operation(client)),
    )
    observed = gateway._signal_and_wait(
        "run-1",
        DECISION_SIGNAL,
        {"decision": "approve"},
        request_id="request-1",
    )

    assert observed["status"] == "running"
    assert client.handle.signals == 0
    assert client.handle.query_args[0] == "request-1"
    assert len(client.handle.query_args[1]) == 64
    gateway.close()


def test_gateway_expired_decision_validation_yields_to_original_observation(monkeypatch):
    class Handle:
        def __init__(self):
            self.response = {"state": "pending", "seen": False}
            self.signals = 0

        async def query(self, name, **kwargs):
            return copy.deepcopy(self.response)

        async def signal(self, *args, **kwargs):
            self.signals += 1

    class Client:
        def __init__(self):
            self.handle = Handle()

        def get_workflow_handle(self, run_id):
            return self.handle

    client = Client()
    gateway = TemporalGateway(client=client)
    monkeypatch.setattr(
        gateway,
        "_run_snapshot",
        lambda run_id: {
            "status": "expired",
            "approval_expires_at": None,
            "artifact_revision": "rev-1",
        },
    )
    monkeypatch.setattr(
        gateway,
        "_call",
        lambda operation, timeout=None: asyncio.run(operation(client)),
    )

    with pytest.raises(GatewayError) as rejected:
        gateway.decide("run-1", "rev-1", "approve", "reviewer-a", request_id="new-request")
    assert rejected.value.code == "approval_expired"
    assert client.handle.signals == 0

    client.handle.response = {
        "state": "completed",
        "accepted": True,
        "status": "running",
        "request_id": "original-request",
    }
    gateway.decide(
        "run-1", "rev-1", "approve", "reviewer-a", request_id="original-request"
    )
    assert client.handle.signals == 0
    gateway.close()


def test_gateway_stable_reconcile_retry_carries_actor_after_state_advance(harness, monkeypatch):
    factory, _ = harness
    run_id = create_run(
        factory,
        [activity_node("publish", effect=effect_spec("non_confirmable"))],
    )
    with factory() as session:
        run = session.get(Run, run_id)
        run.status = "succeeded"
        effect = session.scalar(select(Effect).where(Effect.run_id == run_id))
        effect.status = "reconciled"
        effect.receipt_ref = "receipt-1"
        effect_key = effect.effect_key
        session.commit()

    gateway = TemporalGateway(session_factory=factory, client=object())
    captured = {}

    def fake_signal(run_id, signal, payload, *, request_id=None):
        captured.update(payload)
        captured["request_id"] = request_id
        return {"accepted": True}

    monkeypatch.setattr(gateway, "_signal_and_wait", fake_signal)
    gateway.reconcile(
        run_id,
        effect_key,
        "confirmed",
        evidence="receipt-1",
        actor="operator-a",
        request_id="request-reconcile",
    )

    assert captured["actor"] == "operator-a"
    assert captured["request_id"] == "request-reconcile"
    gateway.close()


def test_worker_passes_node_schema_overrides_to_adk(harness):
    factory, activities = harness
    node = activity_node("work")
    node["input_schema"] = {
        "type": "object",
        "properties": {"topic": {"type": "string"}},
        "required": ["topic"],
        "additionalProperties": False,
    }
    node["output_schema"] = {
        "type": "object",
        "properties": {
            "value": {"type": "string"},
            "extra": {"type": "integer"},
        },
        "required": ["value", "extra"],
        "additionalProperties": False,
    }
    node["resolved_agent"]["input_schema"] = {
        "type": "object",
        "properties": {},
        "additionalProperties": False,
    }
    node["resolved_agent"]["model_policy"]["output"] = {"value": "work", "extra": 7}
    run_id = create_run(factory, [node])
    activities.start_execution(identity(run_id))
    payload = agent_payload(factory, activities, run_id, "work")

    result = execute_agent(activities, payload)

    assert activities.artifacts.read(result["output_ref"]) == {"value": "work", "extra": 7}
