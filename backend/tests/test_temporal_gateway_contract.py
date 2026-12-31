from __future__ import annotations

import asyncio
import copy
from datetime import timedelta
from threading import Event, Thread
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import func, select
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError

import app.temporal as temporal_module
from app.models import NodeAttempt, Run
from app.temporal import (
    AGENT_ACTIVITY,
    EFFECT_ACTIVITY,
    WORKFLOW_NAME,
    ExecutionWorkflow,
    GatewayError,
    TemporalGateway,
)
from app.worker import ConcurrencyLimiter
from test_temporal import activity_node, create_run, harness


class _Bridge:
    def call(self, coroutine: Any, timeout: float) -> Any:
        del timeout
        return asyncio.run(coroutine)

    def close(self) -> None:
        pass


def _gateway(client: Any, monkeypatch: pytest.MonkeyPatch) -> tuple[TemporalGateway, list[dict[str, Any]]]:
    gateway = TemporalGateway(
        session_factory=lambda: None,
        client=client,
        observation_timeout=0.01,
    )
    gateway._bridge = _Bridge()
    outcomes: list[dict[str, Any]] = []
    snapshot = {
        "run_id": "run-1",
        "tenant_id": "tenant-a",
        "status": "queued",
        "graph": {"nodes": []},
        "inputs": {"topic": "durable execution"},
        "pinned": {"revision": 1},
    }
    monkeypatch.setattr(
        gateway,
        "_settings",
        SimpleNamespace(temporal_task_queue="contract"),
    )
    monkeypatch.setattr(gateway, "_run_snapshot", lambda run_id: copy.deepcopy(snapshot))
    monkeypatch.setattr(
        gateway,
        "_record_workflow_outcome",
        lambda run_id, **outcome: outcomes.append({"run_id": run_id, **outcome}),
    )
    return gateway, outcomes


def test_initial_start_success_uses_one_idempotent_workflow_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange: a fake client acknowledges the first and only start RPC.
    class Client:
        def __init__(self) -> None:
            self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

        async def start_workflow(self, *args: Any, **kwargs: Any) -> None:
            self.calls.append((args, kwargs))

        def get_workflow_handle(self, run_id: str) -> Any:
            raise AssertionError("a successful initial start needs no recovery lookup")

    client = Client()
    gateway, outcomes = _gateway(client, monkeypatch)
    try:
        # Act
        gateway.start_run("run-1")
    finally:
        gateway.close()

    # Assert
    assert len(client.calls) == 1
    args, kwargs = client.calls[0]
    assert args == (WORKFLOW_NAME,)
    assert kwargs == {
        "arg": {
            "run_id": "run-1",
            "tenant_id": "tenant-a",
            "graph": {"nodes": []},
            "inputs": {"topic": "durable execution"},
            "pinned": {"revision": 1},
            "task_queue": "contract",
        },
        "id": "run-1",
        "task_queue": "contract",
        "id_reuse_policy": WorkflowIDReusePolicy.REJECT_DUPLICATE,
        "id_conflict_policy": WorkflowIDConflictPolicy.FAIL,
        "rpc_timeout": timedelta(seconds=10),
    }
    assert outcomes == []


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG-006: an initial start timeout escapes as a raw TimeoutError instead of "
        "the classified ambiguous gateway error required for safe idempotent retry"
    ),
)
def test_initial_start_timeout_is_ambiguous_and_never_blindly_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange: both the start acknowledgement and any recovery observation are
    # unavailable, so the only safe public outcome is a classified ambiguity.
    class Handle:
        async def describe(self) -> Any:
            raise TimeoutError("description unavailable")

    class Client:
        def __init__(self) -> None:
            self.start_calls = 0

        async def start_workflow(self, *args: Any, **kwargs: Any) -> None:
            self.start_calls += 1
            raise TimeoutError("start acknowledgement lost")

        def get_workflow_handle(self, run_id: str) -> Handle:
            return Handle()

    client = Client()
    gateway, outcomes = _gateway(client, monkeypatch)
    try:
        # Act
        with pytest.raises(GatewayError) as caught:
            gateway.start_run("run-1")
    finally:
        gateway.close()

    # Assert
    assert caught.value.status_code == 504
    assert caught.value.code == "signal_observation_timeout"
    assert caught.value.details["run_id"] == "run-1"
    assert client.start_calls == 1
    assert outcomes == []


def _dispatch_node(*, tools: list[str] | None = None, effect_mode: str | None = None) -> dict[str, Any]:
    effect = None
    if effect_mode is not None:
        effect = {"mode": effect_mode, "operation": "publish", "destination": "mock"}
    return {
        "id": "work",
        "tools": tools or [],
        "effect": effect,
        "resolved_agent": {
            "resource_limits": {
                "max_attempts": 2,
                "retry_initial_interval_s": 0.25,
                "retry_max_interval_s": 4.0,
                "max_wall_clock_s": 7,
            }
        },
    }


@pytest.mark.parametrize(
    ("activity_name", "node", "expected_queue", "expected_attempts"),
    [
        (AGENT_ACTIVITY, _dispatch_node(), "contract:model", 2),
        (AGENT_ACTIVITY, _dispatch_node(tools=["search"]), "contract:tool", 2),
        (
            AGENT_ACTIVITY,
            _dispatch_node(effect_mode="non_confirmable"),
            "contract:model",
            2,
        ),
        (
            EFFECT_ACTIVITY,
            _dispatch_node(effect_mode="non_confirmable"),
            "contract:publish",
            1,
        ),
        (
            EFFECT_ACTIVITY,
            _dispatch_node(effect_mode="dedup"),
            "contract:publish",
            3,
        ),
    ],
)
@pytest.mark.asyncio
async def test_activity_dispatch_passes_queue_retry_and_timeout_arguments(
    monkeypatch: pytest.MonkeyPatch,
    activity_name: str,
    node: dict[str, Any],
    expected_queue: str,
    expected_attempts: int,
) -> None:
    # Arrange: capture the exact Temporal activity options at the workflow boundary.
    workflow = ExecutionWorkflow()
    workflow._manifest = {
        "run_id": "run-1",
        "tenant_id": "tenant-a",
        "task_queue": "contract",
    }
    captured: dict[str, Any] = {}

    async def execute_activity(name: str, **kwargs: Any) -> dict[str, Any]:
        captured["name"] = name
        captured.update(kwargs)
        return {"status": "succeeded"}

    monkeypatch.setattr(temporal_module.workflow, "execute_activity", execute_activity)
    payload = {"run_id": "run-1", "tenant_id": "tenant-a", "node_id": "work"}

    # Act
    result = await workflow._activity(activity_name, payload, node=node)

    # Assert
    assert result == {"status": "succeeded"}
    assert captured["name"] == activity_name
    assert captured["args"] == [payload]
    assert captured["task_queue"] == expected_queue
    assert captured["start_to_close_timeout"] == timedelta(seconds=7)
    assert captured["schedule_to_close_timeout"] == timedelta(
        seconds=7 * expected_attempts + 30
    )
    policy = captured["retry_policy"]
    assert policy.maximum_attempts == expected_attempts
    assert policy.initial_interval == timedelta(seconds=0.25)
    assert policy.maximum_interval == timedelta(seconds=4)
    assert policy.backoff_coefficient == 2.0
    assert policy.non_retryable_error_types == temporal_module.NON_RETRYABLE_ERRORS
    assert captured["cancellation_type"] == temporal_module.workflow.ActivityCancellationType.TRY_CANCEL
    assert captured["result_type"] is dict


def test_wrong_tenant_agent_activity_is_not_found_before_model_or_attempt_writes(
    harness: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange: the run belongs to tenant-a; the activity names tenant-b.
    factory, activities = harness
    run_id = create_run(factory, [activity_node("work")], tenant_id="tenant-a")

    class ForbiddenADK:
        def execute(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("cross-tenant lookup reached the model")

    monkeypatch.setattr(activities, "adk", ForbiddenADK())
    payload = {
        "run_id": run_id,
        "tenant_id": "tenant-b",
        "node_id": "work",
        "input_manifest": {"topic": "durable execution"},
        "missing_optional": [],
        "resource": "model",
    }

    # Act
    with pytest.raises(ApplicationError) as caught:
        activities.execute_agent(
            payload,
            _info=SimpleNamespace(activity_id="wrong-tenant-activity", attempt=1),
        )

    # Assert: existence is not disclosed and no tenant-b work is persisted.
    assert caught.value.type == "run_not_found"
    with factory() as session:
        run = session.get(Run, run_id)
        assert run.tenant_id == "tenant-a"
        assert run.status == "queued"
        assert session.scalar(
            select(func.count()).select_from(NodeAttempt).where(NodeAttempt.run_id == run_id)
        ) == 0


@pytest.mark.parametrize("fail_inside_slot", [False, True])
def test_model_slot_releases_tenant_and_global_permits(fail_inside_slot: bool) -> None:
    # Arrange: both caps are one, so either leaked permit blocks the fake user.
    limiter = ConcurrencyLimiter(tenant_cap=1, global_cap=1)
    if fail_inside_slot:
        with pytest.raises(RuntimeError, match="release me"):
            with limiter.model_slot("tenant-a"):
                raise RuntimeError("release me")
    else:
        with limiter.model_slot("tenant-a"):
            pass

    acquired = Event()
    done = Event()
    errors: list[BaseException] = []

    def acquire_both_resources() -> None:
        try:
            with limiter.model_slot("tenant-a"):
                pass
            with limiter.model_slot("tenant-b"):
                acquired.set()
        except BaseException as exc:
            errors.append(exc)
        finally:
            done.set()

    thread = Thread(target=acquire_both_resources, daemon=True)
    # Act
    thread.start()
    finished = done.wait(timeout=1.0)
    thread.join(timeout=1.0)

    # Assert
    assert finished, "a tenant or global permit leaked"
    assert acquired.is_set()
    assert not thread.is_alive()
    assert errors == []
